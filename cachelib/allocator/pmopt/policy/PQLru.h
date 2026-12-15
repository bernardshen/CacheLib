/*
 * [PMOptimizer] LRU as an MMPQ policy.
 *
 * One queue. Priority = time of the last access, so the least recently used
 * object has the smallest priority and is evicted first. With
 * lruRefreshTime > 0 an object accessed again within that many seconds is
 * not moved (the native MMLru's optimisation); 0 gives exact LRU.
 */
#pragma once

#include <cstdint>
#include <optional>

#include "cachelib/allocator/pmopt/PQPolicy.h"

namespace facebook::cachelib::pmopt {

struct PQLruConfig {
  uint32_t lruRefreshTime{60}; // seconds; 0 = move on every hit
};

class PQLru {
 public:
  using Config = PQLruConfig;
  static constexpr int kMMTypeId = 21;
  static constexpr int kNumQueues = 1;
  static constexpr bool kUsesGhost = false;

  PQLru(const Config& c, uint32_t /* classId */) : cfg_(c) {}

  template <class Obj>
  Prio onInsert(Obj&, bool /* ghostHit */) noexcept {
    return Prio{0, now()};
  }

  template <class Obj>
  std::optional<Prio> onAccess(Obj& o) noexcept {
    const uint32_t cur = nowSec();
    if (cur >= o.updateTime() + cfg_.lruRefreshTime || !o.accessed()) {
      o.markAccessed();
      return Prio{0, now()};
    }
    return std::nullopt;
  }

  template <class Q>
  uint8_t chooseQueue(const Q&) noexcept {
    return 0;
  }

  template <class Obj, class Q>
  Decision onEvict(Obj&, uint8_t /* from */, const Q&) noexcept {
    return Decision::evict(false);
  }

 private:
  Config cfg_;
};

} // namespace facebook::cachelib::pmopt
