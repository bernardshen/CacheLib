/*
 * [PMOptimizer] Types shared by the MMPQ mechanism and its policies.
 * See PMOptimizer cache/src/mmpq/DESIGN.md.
 */
#pragma once

#include <cstdint>

#if defined(__x86_64__)
#include <x86intrin.h>
#endif

#include "cachelib/allocator/Util.h"

namespace facebook::cachelib::pmopt {

// Priority of one object: which queue it is in and its rank inside that
// queue. Inside a queue the object with the smallest `inq` is evicted first.
struct Prio {
  uint8_t qid;
  double inq;
};

// What the policy wants done with the object the mechanism offers for
// eviction: evict it (optionally remembering its key in the ghost set), or
// keep it with a new priority (possibly in another queue) and offer the next.
struct Decision {
  bool keep{false};
  bool toGhost{false};
  Prio prio{0, 0.0};

  static Decision evict(bool ghost) {
    Decision d;
    d.toGhost = ghost;
    return d;
  }
  static Decision keepAs(Prio p) {
    Decision d;
    d.keep = true;
    d.prio = p;
    return d;
  }
};

// A cheap monotonic clock for priorities: the CPU's own counter, read
// without any shared memory (1 GHz on this machine's Arm cores; TSC on x86).
inline uint64_t cycles() noexcept {
#if defined(__aarch64__)
  uint64_t v;
  asm volatile("mrs %0, cntvct_el0" : "=r"(v));
  return v;
#elif defined(__x86_64__)
  return __rdtsc();
#else
  return static_cast<uint64_t>(util::getCurrentTimeNs());
#endif
}

inline double now() noexcept { return static_cast<double>(cycles()); }

inline uint32_t nowSec() noexcept {
  return static_cast<uint32_t>(util::getCurrentTimeSec());
}

} // namespace facebook::cachelib::pmopt
