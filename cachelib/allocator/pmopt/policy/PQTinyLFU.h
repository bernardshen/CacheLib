/*
 * [PMOptimizer] TinyLFU as an MMPQ policy (same decisions as the native
 * MMTinyLFU).
 *
 * Two queues, Tiny (a window, tinySizePercent of all objects) and Main, each
 * ordered by last access time (LRU). A count-min sketch over all accesses is
 * the policy's global state; it is updated under the container lock and
 * halved every windowToCacheSizeRatio x capacity accesses.
 *
 * On insert the new object enters Tiny; if Tiny is then over its target
 * size, Tiny's oldest object moves to Main; otherwise the oldest objects of
 * Tiny and Main are compared by frequency and swapped when the newcomer wins
 * (else Main's oldest is refreshed so it cannot block admission forever).
 * Eviction takes Main's oldest if Tiny's oldest has the higher frequency,
 * else Tiny's oldest.
 */
#pragma once

#include <folly/lang/Bits.h>

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "cachelib/allocator/pmopt/PQPolicy.h"
#include "cachelib/common/CountMinSketch.h"

namespace facebook::cachelib::pmopt {

struct PQTinyLFUConfig {
  uint32_t lruRefreshTime{60};       // seconds; 0 = update on every hit
  size_t windowToCacheSizeRatio{32}; // decay period, in multiples of capacity
  size_t tinySizePercent{1};
  bool newcomerWinsOnTie{true};
};

class PQTinyLFU {
 public:
  using Config = PQTinyLFUConfig;
  static constexpr int kMMTypeId = 24;
  static constexpr int kNumQueues = 2;
  static constexpr uint8_t kMain = 0;
  static constexpr uint8_t kTiny = 1;
  static constexpr bool kUsesGhost = false;

  PQTinyLFU(const Config& c, uint32_t /* classId */) : cfg_(c) {
    growCounters(0);
  }

  template <class Obj>
  Prio onInsert(Obj&, bool /* ghostHit */) noexcept {
    return Prio{kTiny, now()};
  }

  // Called under the lock right after the new object was inserted.
  template <class Obj, class Q>
  void afterInsert(Obj& inserted, Q& q) noexcept {
    countAccess(inserted.hash64());
    const size_t total = q.total();
    const size_t expectedTiny = cfg_.tinySizePercent * total / 100;
    if (q.size(kTiny) > expectedTiny) {
      auto tinyOldest = q.min(kTiny);
      q.move(*tinyOldest, Prio{kMain, now()});
    } else {
      maybePromoteTail(q);
    }
    growCounters(total);
  }

  template <class Obj>
  std::optional<Prio> onAccess(Obj& o) noexcept {
    const uint32_t cur = nowSec();
    if (cur >= o.updateTime() + cfg_.lruRefreshTime || !o.accessed()) {
      o.markAccessed();
      return Prio{o.qid(), now()};
    }
    return std::nullopt;
  }

  // Called under the lock when onAccess asked for a priority change.
  template <class Obj>
  void onAccessLocked(Obj& o) noexcept {
    countAccess(o.hash64());
  }

  template <class Q>
  uint8_t chooseQueue(const Q& q) noexcept {
    if (q.size(kMain) == 0) {
      return kTiny;
    }
    if (q.size(kTiny) == 0) {
      return kMain;
    }
    return admitToMain(*q.min(kTiny), *q.min(kMain)) ? kMain : kTiny;
  }

  template <class Obj, class Q>
  Decision onEvict(Obj&, uint8_t /* from */, const Q&) noexcept {
    return Decision::evict(false);
  }

 private:
  static constexpr size_t kDefaultCapacity = 100;
  static constexpr size_t kHashCount = 4;
  static constexpr size_t kErrorThreshold = 5;
  static constexpr double kDecayFactor = 0.5;

  template <class Obj>
  bool admitToMain(const Obj& tiny, const Obj& main) const noexcept {
    const auto tinyFreq = freq_.getCount(tiny.hash64());
    const auto mainFreq = freq_.getCount(main.hash64());
    return cfg_.newcomerWinsOnTie ? tinyFreq >= mainFreq : tinyFreq > mainFreq;
  }

  template <class Q>
  void maybePromoteTail(Q& q) noexcept {
    auto mainOldest = q.min(kMain);
    auto tinyOldest = q.min(kTiny);
    if (!mainOldest || !tinyOldest) {
      return;
    }
    if (admitToMain(*tinyOldest, *mainOldest)) {
      // swap the two: the newcomer goes to the back of Main, Main's oldest
      // becomes Tiny's oldest (next to be evicted)
      const double tinyMin = q.minPrio(kTiny);
      q.move(*tinyOldest, Prio{kMain, now()});
      q.move(*mainOldest, Prio{kTiny, tinyMin - 1.0});
      return;
    }
    // a frequent object at the head of Main would block admissions for a
    // long time; refresh it
    q.move(*mainOldest, Prio{kMain, now()});
  }

  void countAccess(uint64_t h) noexcept {
    freq_.increment(h);
    if (++windowSize_ == maxWindowSize_) {
      windowSize_ >>= 1;
      freq_.decayCountsBy(kDecayFactor);
    }
  }

  // Double the sketch when the cache has grown past twice its old size.
  void growCounters(size_t total) noexcept {
    if (capacity_ != 0 && 2 * capacity_ > total) {
      return;
    }
    capacity_ = std::max(total, kDefaultCapacity);
    windowSize_ = 0;
    maxWindowSize_ = capacity_ * cfg_.windowToCacheSizeRatio;
    size_t numCounters =
        static_cast<size_t>(std::exp(1.0) * maxWindowSize_ / kErrorThreshold);
    numCounters = folly::nextPowTwo(numCounters);
    freq_ = facebook::cachelib::util::CountMinSketch(numCounters, kHashCount);
  }

  Config cfg_;
  facebook::cachelib::util::CountMinSketch freq_{};
  size_t capacity_{0};
  size_t windowSize_{0};
  size_t maxWindowSize_{0};
};

} // namespace facebook::cachelib::pmopt
