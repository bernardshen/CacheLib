/*
 * [PMOptimizer] S4-FIFO with fixed parameters as an MMPQ policy (same
 * decisions as the fork's MMS4FIFO once its parameters are fixed).
 *
 * S3-FIFO plus a 2-bit frequency and five parameters:
 *   tinySizePercent      size of Tiny, in percent of all objects
 *   ghostSizePercent     size of the ghost set, in percent of all objects
 *   moveToMainThreshold  frequency needed for Tiny -> Main promotion
 *   smallSkipRatio       a hit on a Tiny object younger than this fraction of
 *                        Tiny (in insertions) does not count
 *   ghostToMainThreshold <= 0: a ghost hit is inserted into Main; otherwise
 *                        into Tiny
 * Parameters can be loaded per allocation class from the JSON file written
 * by PMOptimizer's learning run (same format as MMS4FIFO's fixedParamsFile).
 */
#pragma once

#include <folly/Conv.h>
#include <folly/dynamic.h>
#include <folly/json.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>

#include "cachelib/allocator/pmopt/PQPolicy.h"

namespace facebook::cachelib::pmopt {

struct PQS4FIFOConfig {
  size_t tinySizePercent{10};
  size_t ghostSizePercent{90};
  int moveToMainThreshold{1};
  double smallSkipRatio{0.0};
  int ghostToMainThreshold{0};
  // if non-empty: {"<classId>": {tinySizePercent, ghostSizePercent,
  // moveToMainThreshold, smallSkipRatio, ghostToMainThreshold}, ...}
  std::string fixedParamsFile{};
};

class PQS4FIFO {
 public:
  using Config = PQS4FIFOConfig;
  static constexpr int kMMTypeId = 23;
  static constexpr int kNumQueues = 2;
  static constexpr uint8_t kMain = 0;
  static constexpr uint8_t kTiny = 1;
  static constexpr bool kUsesGhost = true;

  // per-object state: how many Tiny insertions had happened when the object
  // entered Tiny (the native container keeps this in the hook's time field)
  struct ObjState {
    uint32_t tinyInsertsAtInsert;
  };

  PQS4FIFO(const Config& c, uint32_t classId) : cfg_(c) {
    if (!cfg_.fixedParamsFile.empty()) {
      loadFixedParams(classId);
    }
  }
  PQS4FIFO(const PQS4FIFO& o) : cfg_(o.cfg_) {
    tinyInserts_.store(o.tinyInserts_.load());
  }
  PQS4FIFO(PQS4FIFO&& o) noexcept : PQS4FIFO(static_cast<const PQS4FIFO&>(o)) {}
  PQS4FIFO& operator=(PQS4FIFO&& o) noexcept {
    return *this = static_cast<const PQS4FIFO&>(o);
  }
  PQS4FIFO& operator=(const PQS4FIFO& o) {
    cfg_ = o.cfg_;
    tinyInserts_.store(o.tinyInserts_.load());
    return *this;
  }

  template <class Obj>
  Prio onInsert(Obj& o, bool ghostHit) noexcept {
    if (ghostHit && cfg_.ghostToMainThreshold <= 0) {
      return Prio{kMain, now()};
    }
    // remember how many Tiny insertions had happened: the object's "age" in
    // Tiny is measured in insertions, as in the native container
    o.setState(ObjState{tinyInserts_.fetch_add(1, std::memory_order_relaxed)});
    return Prio{kTiny, now()};
  }

  template <class Obj>
  std::optional<Prio> onAccess(Obj& o) noexcept {
    if (o.qid() == kTiny && cfg_.smallSkipRatio > 0) {
      // wraps correctly as long as fewer than 2^31 insertions happened since
      const int64_t age = static_cast<int64_t>(static_cast<uint32_t>(
          tinyInserts_.load(std::memory_order_relaxed) -
          o.state().tinyInsertsAtInsert));
      const int64_t threshold =
          static_cast<int64_t>(cfg_.smallSkipRatio * o.queueSize(kTiny));
      if (age >= threshold) {
        o.incFreq();
      }
    } else {
      o.incFreq();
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
      if (q.size(kTiny) > target && o.freq() >= cfg_.moveToMainThreshold) {
        o.resetFreq();
        return Decision::keepAs(Prio{kMain, now()});
      }
      return Decision::evict(/* toGhost */ true);
    }
    if (o.freq() > 0) {
      o.decFreq();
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

  const Config& config() const noexcept { return cfg_; }

 private:
  void loadFixedParams(uint32_t classId) {
    std::ifstream in(cfg_.fixedParamsFile);
    if (!in) {
      throw std::invalid_argument("cannot open S4FIFO fixed params file " +
                                  cfg_.fixedParamsFile);
    }
    std::string text((std::istreambuf_iterator<char>(in)),
                     std::istreambuf_iterator<char>());
    const auto all = folly::parseJson(text);
    const auto key = folly::to<std::string>(classId);
    if (!all.count(key)) {
      return; // class never learned: keep the configured defaults
    }
    const auto& p = all[key];
    cfg_.tinySizePercent = p["tinySizePercent"].asInt();
    cfg_.ghostSizePercent = p["ghostSizePercent"].asInt();
    cfg_.moveToMainThreshold = p["moveToMainThreshold"].asInt();
    cfg_.smallSkipRatio = p["smallSkipRatio"].asDouble();
    cfg_.ghostToMainThreshold = p["ghostToMainThreshold"].asInt();
  }

  Config cfg_;
  // number of insertions into Tiny so far (the native sCounter_)
  std::atomic<uint32_t> tinyInserts_{0};
};

} // namespace facebook::cachelib::pmopt
