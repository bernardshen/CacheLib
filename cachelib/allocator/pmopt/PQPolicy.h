/*
 * [PMOptimizer] Types shared by the MMPQ mechanism and its policies.
 * See PMOptimizer cache/src/mmpq/DESIGN.md.
 */
#pragma once

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <type_traits>

#if defined(__x86_64__)
#include <x86intrin.h>
#endif

#include "cachelib/allocator/Util.h"

namespace facebook::cachelib::pmopt {

// One (queue, priority) pair. Inside a queue the object with the smallest
// `inq` is evicted first.
struct Prio {
  uint8_t qid;
  double inq;
};

// The queues an object is in, each with its priority. A policy whose objects
// are in exactly one queue can use a plain Prio wherever a PrioSet is
// expected. N is at most the policy's kMaxMemberships.
template <int N>
struct PrioSet {
  uint8_t n{0};
  Prio p[N]{};

  PrioSet() noexcept {}
  PrioSet(Prio a) noexcept : n(1) { p[0] = a; } // NOLINT: implicit on purpose
  PrioSet(std::initializer_list<Prio> l) noexcept {
    for (const auto& a : l) {
      add(a);
    }
  }
  void add(Prio a) noexcept {
    if (n < N) {
      p[n++] = a;
    }
  }
  const Prio* begin() const noexcept { return p; }
  const Prio* end() const noexcept { return p + n; }
};

// What the ghost set knows about a key that is being inserted: whether it
// was evicted recently and, for policies with kGhostTagged, the tag the
// policy attached when it evicted the key.
struct GhostHit {
  bool hit{false};
  uint64_t tag{0};
  operator bool() const noexcept { return hit; } // NOLINT: implicit on purpose
};

// What the policy wants done with the object the mechanism offers for
// eviction: evict it (optionally remembering its key, with a tag, in the
// ghost set), or keep it with new queue memberships and priorities, after
// which the mechanism offers the next candidate.
template <int N>
struct DecisionT {
  bool keep{false};
  bool toGhost{false};
  uint64_t ghostTag{0};
  PrioSet<N> prios{};

  static DecisionT evict(bool ghost, uint64_t tag = 0) noexcept {
    DecisionT d;
    d.toGhost = ghost;
    d.ghostTag = tag;
    return d;
  }
  static DecisionT keepAs(PrioSet<N> ps) noexcept {
    DecisionT d;
    d.keep = true;
    d.prios = ps;
    return d;
  }
};
using Decision = DecisionT<1>;

namespace detail {
// Optional declarations of a policy and their defaults.
template <class P>
constexpr int maxMemberships() noexcept {
  if constexpr (requires { P::kMaxMemberships; }) {
    return P::kMaxMemberships;
  } else {
    return 1;
  }
}
template <class P>
constexpr bool ghostTagged() noexcept {
  if constexpr (requires { P::kGhostTagged; }) {
    return P::kGhostTagged;
  } else {
    return false;
  }
}
struct NoState {};
template <class P, class = void>
struct ObjStateOf {
  using type = NoState;
  static constexpr size_t bytes = 0;
};
template <class P>
struct ObjStateOf<P, std::void_t<typename P::ObjState>> {
  using type = typename P::ObjState;
  static constexpr size_t bytes = sizeof(type);
};
// N raw bytes; no storage at all for N == 0.
template <size_t N>
struct Bytes {
  uint8_t b[N];
  uint8_t* data() noexcept { return b; }
  const uint8_t* data() const noexcept { return b; }
};
template <>
struct Bytes<0> {
  uint8_t* data() noexcept { return nullptr; }
  const uint8_t* data() const noexcept { return nullptr; }
};
} // namespace detail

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
