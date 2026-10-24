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

#include "cachelib/allocator/HitsPerSlabAdaptiveStrategy.h"

#include <folly/Format.h>
#include <folly/logging/xlog.h>

#include <algorithm>
#include <cmath>
#include <limits>

#include "cachelib/allocator/Util.h"

namespace facebook::cachelib {

namespace {
constexpr double kInf = std::numeric_limits<double>::infinity();
}

HitsPerSlabAdaptiveStrategy::HitsPerSlabAdaptiveStrategy(Config config)
    : RebalanceStrategy(HitsPerSlabAdaptive), config_(std::move(config)) {}

size_t HitsPerSlabAdaptiveStrategy::updateSignal(const Config& config,
                                                 PoolId pid,
                                                 const PoolStats& stats) {
  auto& classes = signal_[pid];
  size_t withHits = 0;
  for (const auto cid : stats.getClassIds()) {
    auto& s = classes[cid];
    const uint64_t cumulative = stats.numHitsForClass(cid);
    // counters can drop when thread stats go away; count that as 0 hits
    const double hits = cumulative > s.lastHits && s.seen
                            ? static_cast<double>(cumulative - s.lastHits)
                            : 0.0;
    if (!s.seen) {
      // first observation: baseline only
      s.seen = true;
    } else if (!s.primed) {
      s.smoothedHits = hits;
      s.primed = true;
    } else {
      s.smoothedHits =
          config.retention * s.smoothedHits + (1.0 - config.retention) * hits;
    }
    s.lastHits = cumulative;
    if (hits > 0) {
      ++withHits;
    }
  }
  return withHits;
}

size_t HitsPerSlabAdaptiveStrategy::classesWithHitsSinceMove(
    PoolId pid, const PoolStats& stats) const {
  const auto& poolState = getPoolState(pid);
  size_t withHits = 0;
  for (const auto cid : stats.getClassIds()) {
    if (poolState.at(cid).deltaHits(stats) > 0) {
      ++withHits;
    }
  }
  return withHits;
}

double HitsPerSlabAdaptiveStrategy::hitsPerSlab(const Config& config,
                                                PoolId pid,
                                                ClassId cid,
                                                const PoolStats& stats) const {
  if (config.signal == Signal::kSinceMove) {
    // HitsPerSlabStrategy's value, including its integer division
    return static_cast<double>(getPoolState(pid).at(cid).deltaHitsPerSlab(stats));
  }
  const auto nSlab = stats.numSlabsForClass(cid);
  if (nSlab == 0) {
    return 0.0;
  }
  return signal_.at(pid).at(cid).smoothedHits / static_cast<double>(nSlab);
}

double HitsPerSlabAdaptiveStrategy::projected(const Config& config,
                                              PoolId pid,
                                              ClassId cid,
                                              const PoolStats& stats) const {
  if (config.signal == Signal::kSinceMove) {
    // UINT64_MAX for a single-slab class, as HitsPerSlabStrategy
    return static_cast<double>(
        getPoolState(pid).at(cid).projectedDeltaHitsPerSlab(stats));
  }
  const auto nSlab = stats.numSlabsForClass(cid);
  if (nSlab <= 1) {
    return kInf;
  }
  return signal_.at(pid).at(cid).smoothedHits / static_cast<double>(nSlab - 1);
}

// Same filters and order as HitsPerSlabStrategy::pickVictim, with the hold-off
// optional and the score taken from the configured signal.
ClassId HitsPerSlabAdaptiveStrategy::pickVictim(const Config& config,
                                                PoolId pid,
                                                const PoolStats& stats) {
  auto victims = stats.getClassIds();
  victims =
      filterByNumEvictableSlabs(stats, std::move(victims), config.minSlabs);
  if (config.holdOff) {
    victims = filterVictimsByHoldOff(pid, stats, std::move(victims));
  }
  if (config.minLruTailAge != 0) {
    victims =
        filterByMinTailAge(stats, std::move(victims), config.minLruTailAge);
  }
  if (victims.empty()) {
    return Slab::kInvalidClassId;
  }

  const auto& poolState = getPoolState(pid);
  auto victimClassId = pickVictimByFreeMem(
      victims, stats, config.getFreeMemThreshold(), poolState);
  if (victimClassId != Slab::kInvalidClassId) {
    return victimClassId;
  }

  if (config.maxLruTailAge != 0) {
    auto maxAgeVictims = filter(
        victims,
        [&](ClassId cid) {
          return stats.evictionAgeForClass(cid) < config.maxLruTailAge;
        },
        folly::sformat(" candidates with less than {} seconds for tail age",
                       config.maxLruTailAge));
    if (!maxAgeVictims.empty()) {
      victims = std::move(maxAgeVictims);
    }
  }

  return *std::min_element(
      victims.begin(), victims.end(), [&](ClassId a, ClassId b) {
        return projected(config, pid, a, stats) <
               projected(config, pid, b, stats);
      });
}

// Same filters and order as HitsPerSlabStrategy::pickReceiver.
ClassId HitsPerSlabAdaptiveStrategy::pickReceiver(const Config& config,
                                                  PoolId pid,
                                                  const PoolStats& stats,
                                                  ClassId victim) const {
  auto receivers = stats.getClassIds();
  receivers.erase(victim);

  const auto& poolState = getPoolState(pid);
  receivers = filterByNoEvictions(stats, std::move(receivers), poolState);
  receivers = filterByNumEvictableSlabs(stats, std::move(receivers), 0);

  if (config.maxLruTailAge != 0) {
    auto candidates =
        filterByMaxTailAge(stats, receivers, config.maxLruTailAge);
    if (!candidates.empty()) {
      receivers = std::move(candidates);
    }
  }

  if (receivers.empty()) {
    return Slab::kInvalidClassId;
  }

  return *std::max_element(
      receivers.begin(), receivers.end(), [&](ClassId a, ClassId b) {
        return hitsPerSlab(config, pid, a, stats) <
               hitsPerSlab(config, pid, b, stats);
      });
}

bool HitsPerSlabAdaptiveStrategy::passesFixedGateSinceMove(
    const Config& config,
    PoolId pid,
    const PoolStats& stats,
    ClassId victim,
    ClassId receiver) const {
  const auto& poolState = getPoolState(pid);
  const auto victimProjected =
      poolState.at(victim).projectedDeltaHitsPerSlab(stats);
  const auto receiverDelta = poolState.at(receiver).deltaHitsPerSlab(stats);
  const auto improvement = receiverDelta - victimProjected;
  return !(receiverDelta < victimProjected || improvement < config.minDiff ||
           improvement < config.diffRatio *
                             static_cast<long double>(victimProjected));
}

RebalanceContext HitsPerSlabAdaptiveStrategy::pickVictimAndReceiverImpl(
    const CacheBase& cache, PoolId pid, const PoolStats& poolStats) {
  if (!cache.getPool(pid).allSlabsAllocated()) {
    return kNoOpContext;
  }

  const auto config = getConfigCopy();
  const size_t withHits = config.signal == Signal::kEwma
                              ? updateSignal(config, pid, poolStats)
                              : classesWithHitsSinceMove(pid, poolStats);
  auto& theta = theta_.try_emplace(pid, config.theta0).first->second;
  const bool adaptive = config.gate == Gate::kAdaptive;
  const double thetaBefore = adaptive ? theta : config.diffRatio;

  RebalanceContext ctx;
  ctx.victimClassId = pickVictim(config, pid, poolStats);
  ctx.receiverClassId =
      pickReceiver(config, pid, poolStats, ctx.victimClassId);

  const bool validPair = ctx.victimClassId != ctx.receiverClassId &&
                         ctx.victimClassId != Slab::kInvalidClassId &&
                         ctx.receiverClassId != Slab::kInvalidClassId;
  double recv = -1.0;
  double proj = -1.0;
  double gain = -1.0;  // relative gain r; -1 when there is no candidate pair
  bool move = false;
  if (validPair) {
    recv = hitsPerSlab(config, pid, ctx.receiverClassId, poolStats);
    proj = projected(config, pid, ctx.victimClassId, poolStats);
    gain = proj > 0 ? (recv - proj) / proj : (recv > 0 ? kInf : 0.0);
    if (!adaptive) {
      if (config.signal == Signal::kSinceMove) {
        move = passesFixedGateSinceMove(config, pid, poolStats,
                                        ctx.victimClassId,
                                        ctx.receiverClassId);
      } else {
        const double improvement = recv - proj;
        move = !(recv < proj || improvement < config.minDiff ||
                 improvement < config.diffRatio * proj);
      }
    } else {
      move = recv > proj && gain >= theta;
    }
  }

  const char* branch = "-";
  double decisionEmr = -1.0;
  unsigned int decisionWindow = 0;
  if (move) {
    auto& poolState = getPoolState(pid);
    if (config.holdOff) {
      poolState.at(ctx.receiverClassId).startHoldOff();
    }
    if (config.signal == Signal::kSinceMove) {
      // as HitsPerSlabStrategy: next round looks only at hits since this move
      for (const auto i : poolStats.getClassIds()) {
        poolState[i].updateHits(poolStats);
      }
    }
    if (adaptive) {
      // the controller of MarginalHitsStrategyNew, on the relative gain
      ctx.diffValue = std::min(gain, config.windowGainCap);
      const size_t windowSize = std::max<size_t>(
          1, static_cast<size_t>(withHits * config.emrWindowClassMultiplier));
      recordRebalanceEvent(pid, ctx, windowSize);
      decisionEmr = queryEffectiveMoveRate(pid);
      decisionWindow = getRebalanceEventQueueSize(pid);
      double newTheta = theta;
      if (decisionEmr <= config.emrLow &&
          decisionWindow >= config.thresholdIncMinWindowSize) {
        // set just above the smallest recent gain, so it can also go down
        newTheta = std::max(config.theta0,
                            getMinDiffValueFromRebalanceEvents(pid) +
                                config.thetaStep);
        if (newTheta != theta) {
          branch = "AI";
        }
      } else if (decisionEmr >= config.emrHigh && decisionWindow >= withHits) {
        newTheta = std::max(config.theta0, theta / 2.0);
        if (newTheta != theta) {
          branch = "MD";
        }
      }
      if (newTheta != theta) {
        theta = newTheta;
        clearPoolRebalanceEvent(pid);
      }
    }
  }

  // one line per round once the pool is full
  {
    const auto round = ++round_[pid];
    XLOGF(INFO,
          "HPSA_Threshold: pid: {:2},round: {:8},mode: {}/{},"
          "thetaBefore: {:10.4f},thetaAfter: {:10.4f},emr: {:8.4f},"
          "window: {:6},branch: {:2},r: {:12.4f},moved: {:1},"
          "victim: {:4},receiver: {:4},receiverHps: {:14.4f},"
          "victimProj: {:14.4f}",
          static_cast<int>(pid), round,
          config.signal == Signal::kEwma ? "ewma" : "since-move",
          adaptive ? "adaptive" : "fixed", thetaBefore,
          adaptive ? theta : config.diffRatio, decisionEmr, decisionWindow,
          branch, gain, move ? 1 : 0, static_cast<int>(ctx.victimClassId),
          static_cast<int>(ctx.receiverClassId), recv, proj);
  }

  return move ? ctx : kNoOpContext;
}

// Victim only (allocation failures, pool resizing).
ClassId HitsPerSlabAdaptiveStrategy::pickVictimImpl(const CacheBase&,
                                                    PoolId pid,
                                                    const PoolStats& poolStats) {
  const auto config = getConfigCopy();
  if (config.signal == Signal::kEwma) {
    updateSignal(config, pid, poolStats);
  }
  auto victimClassId = pickVictim(config, pid, poolStats);
  if (config.signal == Signal::kSinceMove) {
    // as HitsPerSlabStrategy::pickVictimImpl
    auto& poolState = getPoolState(pid);
    for (const auto i : poolStats.getClassIds()) {
      poolState[i].updateHits(poolStats);
    }
  }
  return victimClassId;
}

} // namespace facebook::cachelib
