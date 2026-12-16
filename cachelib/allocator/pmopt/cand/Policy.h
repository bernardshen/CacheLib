#pragma once

#include <cstdint>
#include <optional>

#include "cachelib/allocator/pmopt/cand/PQPolicy.h"

namespace facebook::cachelib::pmopt {

// Exact LRU. Every hit updates the last access time.
class EvictionPolicy {
 public:
  struct Config {};
  static constexpr int kMMTypeId = 30;
  static constexpr int kNumQueues = 1;
  static constexpr bool kUsesGhost = false;

  EvictionPolicy(const Config&, uint32_t /* classId */) {}

  template <class Obj>
  Prio onInsert(Obj&, GhostHit) noexcept {
    return Prio{0, now()};
  }

  template <class Obj>
  std::optional<Prio> onAccess(Obj&) noexcept {
    return Prio{0, now()};
  }

  template <class Q>
  uint8_t chooseQueue(const Q&) noexcept {
    return 0;
  }

  template <class Obj, class Q>
  Decision onEvict(Obj&, uint8_t, const Q&) noexcept {
    return Decision::evict(false);
  }
};

} // namespace facebook::cachelib::pmopt
