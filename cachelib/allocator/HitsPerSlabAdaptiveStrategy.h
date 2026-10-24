/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

#pragma once

#include <unordered_map>

#include "cachelib/allocator/RebalanceStrategy.h"

namespace facebook {
namespace cachelib {

// Hits-Per-Slab with Adaptive-Marginal-Hits' adaptivity. Victim and receiver
// are picked as in HitsPerSlabStrategy, but by default the signal is a moving
// average of per-round hits, the gate is a threshold on the relative gain
// tuned from the effective move rate (as in MarginalHitsStrategyNew), and the
// receiver hold-off is off. With signal kSinceMove, gate kFixed and holdOff
// it behaves like HitsPerSlabStrategy.
class HitsPerSlabAdaptiveStrategy : public RebalanceStrategy {
 public:
  enum class Signal { kEwma, kSinceMove };
  enum class Gate { kAdaptive, kFixed };

  struct Config : public BaseConfig {
    // kEwma: per-round hits, smoothed every round. kSinceMove: hits since the
    // last executed move, as HitsPerSlabStrategy.
    Signal signal{Signal::kEwma};

    // kEwma: weight kept from the previous round's smoothed hits
    // (AMH's movingAverageParam).
    double retention{0.3};

    // kAdaptive: move only if the relative gain reaches theta. kFixed:
    // HitsPerSlabStrategy's absolute + relative gate.
    Gate gate{Gate::kAdaptive};

    // kAdaptive: starting and minimum theta, and the raise step, in units of
    // relative gain (receiver - victim projection) / victim projection.
    double theta0{0.1};
    double thetaStep{0.1};

    // EMR controller, as MarginalHitsStrategyNew.
    double emrLow{0.5};
    double emrHigh{0.95};
    double emrWindowClassMultiplier{2.0};
    unsigned int thresholdIncMinWindowSize{5};

    // Gains recorded in the move window are capped, so that moves away from an
    // idle victim (infinite relative gain) cannot raise theta to infinity.
    double windowGainCap{10.0};

    // HitsPerSlabStrategy's receiver hold-off.
    bool holdOff{false};

    // kFixed: HitsPerSlabStrategy's gate.
    unsigned int minDiff{100};
    double diffRatio{0.1};

    // Shared with HitsPerSlabStrategy.
    unsigned int minSlabs{1};
    unsigned int numSlabsFreeMem{3};
    unsigned int minLruTailAge{0};
    unsigned int maxLruTailAge{0};

    size_t getFreeMemThreshold() const noexcept {
      return numSlabsFreeMem * Slab::kSize;
    }

    Config() noexcept {}
  };

  // Update the config. This will not affect the current rebalancing, but
  // will take effect in the next round
  void updateConfig(const BaseConfig& baseConfig) override final {
    std::lock_guard<std::mutex> l(configLock_);
    config_ = static_cast<const Config&>(baseConfig);
  }

  explicit HitsPerSlabAdaptiveStrategy(Config config = {});

 protected:
  // This returns a copy of the current config.
  Config getConfigCopy() const {
    std::lock_guard<std::mutex> l(configLock_);
    return config_;
  }

  RebalanceContext pickVictimAndReceiverImpl(
      const CacheBase& cache,
      PoolId pid,
      const PoolStats& poolStats) override final;

  ClassId pickVictimImpl(const CacheBase& cache,
                         PoolId pid,
                         const PoolStats& poolStats) override final;

 private:
  struct ClassSignal {
    uint64_t lastHits{0};
    double smoothedHits{0.0};
    bool seen{false};    // baseline taken
    bool primed{false};  // first round folded in
  };

  // kEwma: fold this round's hits into the moving average. Returns the number
  // of classes with hits this round.
  size_t updateSignal(const Config& config,
                      PoolId pid,
                      const PoolStats& stats);

  // Number of classes with hits since the last move (kSinceMove).
  size_t classesWithHitsSinceMove(PoolId pid, const PoolStats& stats) const;

  // The signal the selection and the gate use, in either mode. projected() is
  // hits per slab after losing one slab, +inf for a class with one slab.
  double hitsPerSlab(const Config& config,
                     PoolId pid,
                     ClassId cid,
                     const PoolStats& stats) const;
  double projected(const Config& config,
                   PoolId pid,
                   ClassId cid,
                   const PoolStats& stats) const;

  ClassId pickVictim(const Config& config,
                     PoolId pid,
                     const PoolStats& stats);

  ClassId pickReceiver(const Config& config,
                       PoolId pid,
                       const PoolStats& stats,
                       ClassId victim) const;

  // HitsPerSlabStrategy's gate, with its integer arithmetic (kSinceMove +
  // kFixed must reproduce it exactly).
  bool passesFixedGateSinceMove(const Config& config,
                                PoolId pid,
                                const PoolStats& stats,
                                ClassId victim,
                                ClassId receiver) const;

  Config config_;
  mutable std::mutex configLock_;

  std::unordered_map<PoolId, std::unordered_map<ClassId, ClassSignal>> signal_;
  std::unordered_map<PoolId, double> theta_;
  std::unordered_map<PoolId, uint64_t> round_;
};
} // namespace cachelib
} // namespace facebook
