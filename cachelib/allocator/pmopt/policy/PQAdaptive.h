/*
 * [PMOptimizer] An adaptive policy on MMPQ: two experts, LRU and LFU, and a
 * weight that says how much each is trusted (LeCaR, and the adaptive scheme
 * of Ditto, simplified: no discount by the age of the ghost entry).
 *
 * Every object is in two queues at once: queue 0 is ordered by last access
 * time (the LRU expert's order), queue 1 by access count (the LFU expert's
 * order, ties broken by recency). On eviction an expert is drawn with
 * probability equal to its weight and its queue's minimum is evicted; the key
 * goes to the ghost set tagged with the expert that chose it. When a key in
 * the ghost set is requested again, that expert made a mistake and its weight
 * is reduced.
 *
 * Uses the two optional parts of the MMPQ interface: several memberships per
 * object (kMaxMemberships = 2) and a per-object state (the access count).
 */
#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>

#include "cachelib/allocator/pmopt/PQPolicy.h"

namespace facebook::cachelib::pmopt {

struct PQAdaptiveConfig {
  double learningRate{0.45}; // LeCaR's default
};

class PQAdaptive {
 public:
  using Config = PQAdaptiveConfig;
  static constexpr int kMMTypeId = 25;
  static constexpr int kNumQueues = 2;
  static constexpr int kMaxMemberships = 2;
  static constexpr uint8_t kLru = 0;
  static constexpr uint8_t kLfu = 1;
  static constexpr bool kUsesGhost = true;
  static constexpr bool kGhostTagged = true; // tag = expert that evicted

  struct ObjState {
    uint32_t freq; // accesses since insertion
  };
  using Prios = PrioSet<2>;

  PQAdaptive(const Config& c, uint32_t classId)
      : cfg_(c), rng_(0x9E3779B97F4A7C15ull * (classId + 1)) {}

  // under the lock
  template <class Obj>
  Prios onInsert(Obj& o, GhostHit ghost) noexcept {
    if (ghost.hit) {
      penalize(static_cast<uint8_t>(ghost.tag));
    }
    o.setState(ObjState{1});
    const double t = now();
    return Prios{Prio{kLru, t}, Prio{kLfu, lfuKey(1, t)}};
  }

  // without the lock: every hit moves the object in both queues
  template <class Obj>
  std::optional<Prios> onAccess(Obj& o) noexcept {
    const double t = now();
    return Prios{Prio{kLru, t}, Prio{kLfu, lfuKey(o.state().freq + 1, t)}};
  }

  // under the lock, when the hit is applied
  template <class Obj>
  void onAccessLocked(Obj& o) noexcept {
    ObjState s = o.state();
    ++s.freq;
    o.setState(s);
  }

  // draw the expert whose victim is evicted
  template <class Q>
  uint8_t chooseQueue(const Q&) noexcept {
    return nextUniform() < wLru_ ? kLru : kLfu;
  }

  template <class Obj, class Q>
  DecisionT<2> onEvict(Obj&, uint8_t from, const Q&) noexcept {
    return DecisionT<2>::evict(/* toGhost */ true, /* tag */ from);
  }

  size_t ghostCapacity(size_t total) const noexcept { return total; }

  double lruWeight() const noexcept { return wLru_; }

 private:
  // LFU order: fewer accesses first; among equals, the older access first
  static double lfuKey(uint32_t freq, double t) noexcept {
    return static_cast<double>(freq) + t * 1e-19;
  }

  // the expert that evicted a key which was needed again loses weight
  void penalize(uint8_t expert) noexcept {
    const double k = std::exp(-cfg_.learningRate);
    double wLru = wLru_;
    double wLfu = 1.0 - wLru_;
    if (expert == kLru) {
      wLru *= k;
    } else {
      wLfu *= k;
    }
    wLru_ = std::clamp(wLru / (wLru + wLfu), 0.01, 0.99);
  }

  double nextUniform() noexcept {
    rng_ ^= rng_ << 13;
    rng_ ^= rng_ >> 7;
    rng_ ^= rng_ << 17;
    return static_cast<double>(rng_ >> 11) * (1.0 / 9007199254740992.0);
  }

  Config cfg_;
  double wLru_{0.5};
  uint64_t rng_;
};

} // namespace facebook::cachelib::pmopt
