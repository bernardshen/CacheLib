/*
 * [PMOptimizer] S3-FIFO as an MMPQ policy (same decisions as the fork's
 * MMS3FIFO).
 *
 * Two queues, Tiny and Main, both FIFO: priority = insertion time. New
 * objects enter Tiny, unless their key is in the ghost set, then Main. A hit
 * only sets the access bit (no lock). Eviction takes from Tiny while it is
 * larger than tinySizePercent of the cache (or Main is empty), otherwise
 * from Main. An accessed object at the head of Tiny is promoted to the back
 * of Main instead of evicted; an accessed object at the head of Main is
 * reinserted at the back of Main. Objects evicted from Tiny go to the ghost.
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>

#include "cachelib/allocator/pmopt/PQPolicy.h"

namespace facebook::cachelib::pmopt {

struct PQS3FIFOConfig {
  size_t tinySizePercent{10};  // of all objects
  size_t ghostSizePercent{90}; // of all objects
};

class PQS3FIFO {
 public:
  using Config = PQS3FIFOConfig;
  static constexpr int kMMTypeId = 22;
  static constexpr int kNumQueues = 2;
  static constexpr uint8_t kMain = 0;
  static constexpr uint8_t kTiny = 1;
  static constexpr bool kUsesGhost = true;

  PQS3FIFO(const Config& c, uint32_t /* classId */) : cfg_(c) {}

  template <class Obj>
  Prio onInsert(Obj&, bool ghostHit) noexcept {
    return Prio{ghostHit ? kMain : kTiny, now()};
  }

  template <class Obj>
  std::optional<Prio> onAccess(Obj& o) noexcept {
    if (!o.accessed()) {
      o.markAccessed();
    }
    return std::nullopt;
  }

  template <class Q>
  uint8_t chooseQueue(const Q& q) noexcept {
    const size_t target = cfg_.tinySizePercent * q.total() / 100;
    if (q.size(kTiny) > target || q.size(kMain) == 0) {
      return kTiny;
    }
    return kMain;
  }

  template <class Obj, class Q>
  Decision onEvict(Obj& o, uint8_t from, const Q& q) noexcept {
    if (from == kTiny) {
      const size_t target = cfg_.tinySizePercent * q.total() / 100;
      if (o.accessed() && q.size(kTiny) > target) {
        o.unmarkAccessed();
        return Decision::keepAs(Prio{kMain, now()});
      }
      return Decision::evict(/* toGhost */ true);
    }
    if (o.accessed()) {
      o.unmarkAccessed();
      return Decision::keepAs(Prio{kMain, now()});
    }
    return Decision::evict(false);
  }

  size_t ghostCapacity(size_t total) const noexcept {
    return total * cfg_.ghostSizePercent / 100;
  }

  template <class Obj>
  bool ghostOnRemove(Obj& o) const noexcept {
    return o.qid() == kTiny;
  }

 private:
  Config cfg_;
};

} // namespace facebook::cachelib::pmopt
