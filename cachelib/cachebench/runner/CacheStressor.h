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

#include <folly/Random.h>
#include <folly/ThreadLocal.h>
#include <folly/TokenBucket.h>
#include <folly/fibers/FiberManager.h>
#include <folly/fibers/SimpleLoopController.h>
#include <sched.h>
#include <sys/resource.h>

#include <chrono>
#include <folly/system/ThreadName.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_set>

#include "cachelib/cachebench/cache/Cache.h"
#include "cachelib/cachebench/cache/TimeStampTicker.h"
#include "cachelib/cachebench/runner/Stressor.h"
#include "cachelib/cachebench/util/Config.h"
#include "cachelib/cachebench/util/Exceptions.h"
#include "cachelib/cachebench/util/Parallel.h"
#include "cachelib/cachebench/util/Request.h"
#include "cachelib/cachebench/workload/GeneratorBase.h"

namespace facebook {
namespace cachelib {
namespace cachebench {

constexpr uint32_t kNvmCacheWarmUpCheckRate = 1000;

// Implementation of stressor that uses a workload generator to stress an
// instance of the cache.  All item's value in CacheStressor follows CacheValue
// schema, which contains a few integers for sanity checks use. So it is invalid
// to use item.getMemory and item.getSize APIs.
template <typename Allocator>
class CacheStressor : public Stressor {
 public:
  using CacheT = Cache<Allocator>;
  using Key = typename CacheT::Key;
  using WriteHandle = typename CacheT::WriteHandle;

  // @param cacheConfig   the config to instantiate the cache instance
  // @param config        stress test config
  // @param generator     workload  generator
  CacheStressor(CacheConfig cacheConfig,
                StressorConfig config,
                std::unique_ptr<GeneratorBase>&& generator)
      : config_(std::move(config)),
        throughputStats_(config_.numThreads),
        wg_(std::move(generator)),
        hardcodedString_(genHardcodedString()),
        endTime_{std::chrono::system_clock::time_point::max()} {
    // if either consistency check is enabled or if we want to move
    // items during slab release, we want readers and writers of chained
    // allocs to be synchronized
    typename CacheT::ChainedItemMovingSync movingSync;
    if (config_.usesChainedItems() &&
        (cacheConfig.moveOnSlabRelease || config_.checkConsistency)) {
      lockEnabled_ = true;

      struct CacheStressSyncObj : public CacheT::SyncObj {
        std::unique_lock<folly::SharedMutex> lock;

        CacheStressSyncObj(CacheStressor& s, std::string itemKey)
            : lock{s.chainedItemAcquireUniqueLock(itemKey)} {}
      };
      movingSync = [this](typename CacheT::Item::Key key) {
        return std::make_unique<CacheStressSyncObj>(*this, key.str());
      };
    }

    if (cacheConfig.useTraceTimeStamp &&
        cacheConfig.tickerSynchingSeconds > 0) {
      // When using trace based replay for generating the workload,
      // TimeStampTicker allows syncing the notion of time between the
      // cache and the workload generator based on timestamps in the trace.
      ticker_ = std::make_shared<TimeStampTicker>(
          config_.numThreads, cacheConfig.tickerSynchingSeconds,
          [wg = wg_.get()](double elapsedSecs) {
            wg->renderWindowStats(elapsedSecs, std::cout);
          });
      cacheConfig.ticker = ticker_;
    }
    cacheConfig.nvmWriteBytesCallback =
        std::bind(&CacheStressor<Allocator>::getNvmBytesWritten, this);
    try {
      cache_ = std::make_unique<CacheT>(
          cacheConfig, movingSync, cacheConfig.cacheDir, config_.touchValue);
    } catch (const std::exception& e) {
      XLOG(INFO) << "Exception while creating cache: " << e.what();
      throw;
    }

    if (config_.opPoolDistribution.size() > cache_->numPools()) {
      throw std::invalid_argument(folly::sformat(
          "more pools specified in the test than in the cache. "
          "test: {}, cache: {}",
          config_.opPoolDistribution.size(), cache_->numPools()));
    }
    if (config_.keyPoolDistribution.size() != cache_->numPools()) {
      throw std::invalid_argument(folly::sformat(
          "different number of pools in the test from in the cache. "
          "test: {}, cache: {}",
          config_.keyPoolDistribution.size(), cache_->numPools()));
    }

    if (config_.checkConsistency) {
      cache_->enableConsistencyCheck(wg_->getAllKeys());
    }
    if (config_.opRatePerSec > 0) {
      // opRateBurstSize is default to opRatePerSec if not specified
      rateLimiter_ = std::make_unique<folly::BasicTokenBucket<>>(
          config_.opRatePerSec, config_.opRateBurstSize > 0
                                    ? config_.opRateBurstSize
                                    : config_.opRatePerSec);
    }
  }

  ~CacheStressor() override { finish(); }

  // Start the stress test by spawning the worker threads and waiting for them
  // to finish the stress operations.
  void start() override {
    {
      std::lock_guard<std::mutex> l(timeMutex_);
      startTime_ = std::chrono::system_clock::now();
    }
    std::cout << folly::sformat("Total {:.2f}M ops to be run",
                                config_.numThreads * config_.numOps / 1e6)
              << std::endl;

    stressWorker_ = std::thread([this] {
      std::vector<std::thread> workers;

      for (uint64_t i = 0; i < config_.numThreads; ++i) {
        workers.push_back(
            std::thread([this, i, throughputStats = &throughputStats_.at(i),
                         threadName = folly::sformat("cb_stressor_{}", i)]() {
              folly::setThreadName(threadName);
              pinStressorThread(i);
              runStressorThread(*throughputStats, i);
            }));
      }
      if (config_.measureSec > 0) {
        runMeasureTimer();
      }
      for (auto& worker : workers) {
        worker.join();
      }
      {
        std::lock_guard<std::mutex> l(timeMutex_);
        endTime_ = std::chrono::system_clock::now();
      }
      if (config_.measureSec > 0) {
        printMeasurement();
      } else {
        const auto totals = aggregateThroughputStats();
        const auto stats = getCacheStats();
        std::cout << folly::sformat(
            "PMO_TOTAL get={} get_miss={} set={} set_fail={} evictions={} "
            "inconsistencies={}",
            totals.get, totals.getMiss, totals.set, totals.setFailure,
            stats.numEvictions, stats.inconsistencyCount) << std::endl;
      }
    });
  }

  double getNvmBytesWritten() {
    double bytesWritten = 0;
    if (cache_) {
      bytesWritten = cache_->getNvmBytesWritten();
      XLOG_EVERY_MS(INFO, 60000) << "NVM bytes written: " << bytesWritten;
    } else {
      XLOG_EVERY_MS(INFO, 60000) << "Error, allocator not set";
    }
    return bytesWritten;
  }

  // Block until all stress workers are finished.
  void finish() override {
    if (stressWorker_.joinable()) {
      stressWorker_.join();
    }
    wg_->markShutdown();
    cache_->clearCache(config_.maxInvalidDestructorCount);
  }

  // abort the stress run by indicating to the workload generator and
  // delegating to the base class abort() to stop the test.
  void abort() override {
    wg_->markShutdown();
    Stressor::abort();
  }

  // obtain stats from the cache instance.
  Stats getCacheStats() const override { return cache_->getStats(); }

  // obtain aggregated throughput stats for the stress run so far.
  ThroughputStats aggregateThroughputStats() const override {
    ThroughputStats res{};
    for (const auto& stats : throughputStats_) {
      res += stats;
    }

    return res;
  }

  void renderWorkloadGeneratorStats(uint64_t elapsedTimeNs,
                                    std::ostream& out) const override {
    wg_->renderStats(elapsedTimeNs, out);
  }

  void renderWorkloadGeneratorStats(
      uint64_t elapsedTimeNs, folly::UserCounters& counters) const override {
    wg_->renderStats(elapsedTimeNs, counters);
  }

  uint64_t getTestDurationNs() const override {
    std::lock_guard<std::mutex> l(timeMutex_);
    return std::chrono::nanoseconds{
        std::min(std::chrono::system_clock::now(), endTime_) - startTime_}
        .count();
  }

 private:
  static std::string genHardcodedString() {
    const std::string s = "The quick brown fox jumps over the lazy dog. ";
    std::string val;
    for (int i = 0; i < 4 * 1024 * 1024; i += s.size()) {
      val += s;
    }
    return val;
  }

  folly::SharedMutex& getLock(Key key) {
    auto bucket = MurmurHash2{}(key.data(), key.size()) % locks_.size();
    return locks_[bucket];
  }

  // TODO maintain state on whether key has chained allocs and use it to only
  // lock for keys with chained items.
  auto chainedItemAcquireSharedLock(Key key) {
    using Lock = std::shared_lock<folly::SharedMutex>;
    return lockEnabled_ ? Lock{getLock(key)} : Lock{};
  }
  auto chainedItemAcquireUniqueLock(Key key) {
    using Lock = std::unique_lock<folly::SharedMutex>;
    return lockEnabled_ ? Lock{getLock(key)} : Lock{};
  }

  // populate the input item handle according to the stress setup.
  void populateItem(WriteHandle& handle, const std::string& itemValue = "") {
    if (!config_.populateItem) {
      return;
    }
    XDCHECK(handle);
    XDCHECK_LE(cache_->getSize(handle), 4ULL * 1024 * 1024);
    if (cache_->consistencyCheckEnabled()) {
      cache_->setUint64ToItem(handle, folly::Random::rand64(rng));
    }

    if (!itemValue.empty()) {
      cache_->setStringItem(handle, itemValue);
    } else {
      cache_->setStringItem(handle, hardcodedString_);
    }
  }

  // Runs a number of operations on the cache allocator. The actual
  // operations and key/value used are determined by the workload generator
  // initialized.
  //
  // Throughput and Hit/Miss rates are tracked here as well
  //
  // @param stats       Throughput stats
  // [PMOptimizer] Pin stressor thread `idx` to a CPU if stressorCpus is set.
  void pinStressorThread(uint64_t idx) {
    if (config_.stressorCpus.empty()) {
      return;
    }
    cpu_set_t set;
    CPU_ZERO(&set);
    CPU_SET(config_.stressorCpus[idx % config_.stressorCpus.size()], &set);
    if (sched_setaffinity(0, sizeof(set), &set) != 0) {
      throw std::runtime_error("sched_setaffinity failed for stressor thread");
    }
  }

  // [PMOptimizer] Runs the stress loop on this OS thread. With
  // numClientsPerThread > 1, each logical client is a fiber; a client that
  // waits for a miss penalty yields so the thread keeps serving other clients.
  // All clients of one thread share the per-thread op budget (numOps).
  void runStressorThread(ThroughputStats& stats, uint64_t threadIdx) {
    uint64_t opsIssued = 0;
    measureThread_.reset(new MeasureThreadState{threadIdx});
    const uint64_t nClients = std::max<uint64_t>(1, config_.numClientsPerThread);
    if (nClients == 1) {
      stressByDiscreteDistribution(stats, opsIssued);
    } else {
      folly::fibers::FiberManager::Options opts;
      opts.stackSize = 256 * 1024;
      folly::fibers::FiberManager fm(
          std::make_unique<folly::fibers::SimpleLoopController>(), opts);
      auto& loopController =
          dynamic_cast<folly::fibers::SimpleLoopController&>(
              fm.loopController());
      uint64_t alive = nClients;
      for (uint64_t c = 0; c < nClients; ++c) {
        fm.addTask([this, &stats, &opsIssued, &alive, &loopController]() {
          stressByDiscreteDistribution(stats, opsIssued);
          if (--alive == 0) {
            loopController.stop();
          }
        });
      }
      loopController.loop([]() {});
    }
    // a thread that ran out of trace before the window still has to let the
    // others pass the barrier and must not be waited for
    if (config_.measureSec > 0 && !measureThread_->arrived) {
      measureThread_->arrived = true;
      if (warmedThreads_.fetch_add(1) + 1 == config_.numThreads) {
        beginWindow();
        fprintf(stderr, "PMO_WINDOW_START\n");
        measuring_.store(true);
      }
    }
    wg_->markFinish();
  }

  // [PMOptimizer] Measurement window (see StressorConfig::measureSec).
  struct MeasureThreadState {
    uint64_t idx;
    bool arrived{false}; // reached the warm-up barrier
    bool started{false}; // passed the barrier, start snapshot taken
    bool ended{false};   // end snapshot taken
  };
  struct MeasureSnapshot {
    ThroughputStats atStart{};
    ThroughputStats atEnd{};
    std::chrono::steady_clock::time_point end{};
    bool valid{false};
  };

  bool penaltyActive() const {
    return config_.missPenaltyNs != 0 &&
           (config_.measureSec == 0 ||
            measuring_.load(std::memory_order_relaxed));
  }

  // Called before every operation. Returns false when this logical client
  // should stop (the window is over).
  bool measurePhaseCheck(ThroughputStats& stats, uint64_t opsIssued) {
    if (config_.measureSec == 0) {
      return true;
    }
    auto& t = *measureThread_;
    if (!t.started) {
      const uint64_t warmupPerThread = config_.warmupOps / config_.numThreads;
      if (opsIssued < warmupPerThread) {
        return true;
      }
      if (!t.arrived) {
        t.arrived = true;
        if (warmedThreads_.fetch_add(1) + 1 == config_.numThreads) {
          beginWindow();
          fprintf(stderr, "PMO_WINDOW_START\n");
          measuring_.store(true);
        }
      }
      while (!measuring_.load()) {
        if (folly::fibers::onFiber()) {
          folly::fibers::yield();
        } else {
          std::this_thread::yield();
        }
      }
      if (!t.started) {
        t.started = true;
        measureSnaps_[t.idx].atStart = stats;
      }
    }
    if (measureStop_.load(std::memory_order_relaxed)) {
      if (!t.ended) {
        t.ended = true;
        auto& snap = measureSnaps_[t.idx];
        snap.atEnd = stats;
        snap.end = std::chrono::steady_clock::now();
        snap.valid = true;
      }
      return false;
    }
    return true;
  }

  struct rusage usageStart_{}, usageEnd_{};

  // [PMOptimizer] Resident memory split at the end of the window, in kB, from
  // /proc/self/status: anonymous (cache + metadata), file-backed (the mapped
  // trace) and shared memory. Lets the peak RSS be reported in parts.
  struct RssSplit {
    uint64_t anonKb{0}, fileKb{0}, shmemKb{0};
  } rssEnd_;

  static RssSplit readRssSplit() {
    std::ifstream status("/proc/self/status");
    RssSplit rss;
    int found = 0;
    std::string line;
    while (std::getline(status, line)) {
      // Lines look like "RssAnon:\t  123456 kB".
      uint64_t* field = line.rfind("RssAnon:", 0) == 0    ? &rss.anonKb
                        : line.rfind("RssFile:", 0) == 0  ? &rss.fileKb
                        : line.rfind("RssShmem:", 0) == 0 ? &rss.shmemKb
                                                          : nullptr;
      if (field != nullptr) {
        *field = std::stoull(line.substr(line.find(':') + 1));
        ++found;
      }
    }
    if (found != 3) {
      throw std::runtime_error(
          "RssAnon/RssFile/RssShmem missing in /proc/self/status");
    }
    return rss;
  }

  void beginWindow() {
    if (::getrusage(RUSAGE_SELF, &usageStart_) != 0) {
      throw std::runtime_error("getrusage failed at window start");
    }
    measureStart_ = std::chrono::steady_clock::now();
  }

  // Coordinator: wait for the barrier, keep the window open measureSec.
  void runMeasureTimer() {
    while (!measuring_.load()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    std::this_thread::sleep_for(std::chrono::seconds(config_.measureSec));
    if (::getrusage(RUSAGE_SELF, &usageEnd_) != 0) {
      throw std::runtime_error("getrusage failed at window end");
    }
    rssEnd_ = readRssSplit();
    measureStop_.store(true);
  }

  void printMeasurement() {
    uint64_t ops = 0, get = 0, getMiss = 0, set = 0, setFail = 0;
    double opsRate = 0, getRate = 0, elapsedSum = 0;
    uint64_t nValid = 0;
    for (const auto& snap : measureSnaps_) {
      if (!snap.valid) {
        continue;
      }
      ++nValid;
      const double sec =
          std::chrono::duration<double>(snap.end - measureStart_).count();
      const uint64_t o = snap.atEnd.ops - snap.atStart.ops;
      const uint64_t g = snap.atEnd.get - snap.atStart.get;
      ops += o;
      get += g;
      getMiss += snap.atEnd.getMiss - snap.atStart.getMiss;
      set += snap.atEnd.set - snap.atStart.set;
      setFail += snap.atEnd.setFailure - snap.atStart.setFailure;
      opsRate += o / sec;
      getRate += g / sec;
      elapsedSum += sec;
    }
    auto seconds = [](timeval end, timeval start) {
      return (end.tv_sec - start.tv_sec) + (end.tv_usec - start.tv_usec) * 1e-6;
    };
    const double user = seconds(usageEnd_.ru_utime, usageStart_.ru_utime);
    const double sys = seconds(usageEnd_.ru_stime, usageStart_.ru_stime);
    const double elapsed = nValid ? elapsedSum / nValid : 0.0;
    std::cout << folly::sformat(
                     "PMO_MEASURE threads_valid={} threads={} elapsed_s={:.3f} "
                     "ops={} get={} get_miss={} set={} set_fail={} "
                     "ops_per_s={:.0f} get_per_s={:.0f} miss_ratio={:.6f} "
                     "cpu_user_s={:.6f} cpu_sys_s={:.6f} cpu_pct={:.3f} "
                     "maxrss_mb={:.3f} rss_anon_mb={:.3f} rss_file_mb={:.3f} "
                     "rss_shmem_mb={:.3f}",
                     nValid, config_.numThreads,
                     elapsed, ops, get, getMiss,
                     set, setFail, opsRate, getRate,
                     get ? static_cast<double>(getMiss) / get : 0.0,
                     user, sys, elapsed ? 100 * (user + sys) / elapsed : 0.0,
                     usageEnd_.ru_maxrss / 1024.0, rssEnd_.anonKb / 1024.0,
                     rssEnd_.fileKb / 1024.0, rssEnd_.shmemKb / 1024.0)
              << std::endl;
  }

  // [PMOptimizer] Wait for the miss penalty without holding any lock. Inside a
  // fiber this yields to other logical clients on the same OS thread.
  void waitMissPenalty() {
    if (!penaltyActive()) {
      return;
    }
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::nanoseconds(config_.missPenaltyNs);
    const bool onFiber = folly::fibers::onFiber();
    while (std::chrono::steady_clock::now() < deadline) {
      if (onFiber) {
        folly::fibers::yield();
      }
    }
  }

  void stressByDiscreteDistribution(ThroughputStats& stats,
                                    uint64_t& opsIssued) {
    std::mt19937_64 gen(folly::Random::rand64());
    std::discrete_distribution<> opPoolDist(config_.opPoolDistribution.begin(),
                                            config_.opPoolDistribution.end());
    const uint64_t opDelayBatch = config_.opDelayBatch;
    const uint64_t opDelayNs = config_.opDelayNs;
    const std::chrono::nanoseconds opDelay(opDelayNs);

    const bool needDelay = opDelayBatch != 0 && opDelayNs != 0;
    uint64_t opCounter = 0;
    auto throttleFn = [&] {
      if (needDelay && ++opCounter == opDelayBatch) {
        opCounter = 0;
        std::this_thread::sleep_for(opDelay);
      }
      // Limit the rate if specified.
      limitRate();
    };

    std::optional<uint64_t> lastRequestId = std::nullopt;
    for (; opsIssued < config_.numOps &&
         cache_->getInconsistencyCount() < config_.maxInconsistencyCount &&
         cache_->getInvalidDestructorCount() <
             config_.maxInvalidDestructorCount &&
         !cache_->isNvmCacheDisabled() && !shouldTestStop();
         ++opsIssued) {
      if (!measurePhaseCheck(stats, opsIssued)) {
        break;
      }
      try {
        // at the end of every operation, throttle per the config.
        SCOPE_EXIT { throttleFn(); };
        // detect refcount leaks when run in  debug mode.
#ifndef NDEBUG
        auto checkCnt = [useCombinedLockForIterators =
                             config_.useCombinedLockForIterators](int cnt) {
          // if useCombinedLockForIterators is set handle count can be modified
          // by a different thread
          if (!useCombinedLockForIterators && cnt != 0) {
            throw std::runtime_error(folly::sformat("Refcount leak {}", cnt));
          }
        };
        checkCnt(cache_->getHandleCountForThread());
        SCOPE_EXIT { checkCnt(cache_->getHandleCountForThread()); };
#endif
        ++stats.ops;

        const auto pid = static_cast<PoolId>(opPoolDist(gen));
        const Request& req(getReq(pid, gen, lastRequestId));
        OpType op = req.getOp();
        std::string_view key = req.key;
        std::string oneHitKey;
        if (op == OpType::kLoneGet || op == OpType::kLoneSet) {
          oneHitKey = Request::getUniqueKey();
          key = oneHitKey;
        }

        OpResultType result(OpResultType::kNop);
        switch (op) {
        case OpType::kLoneSet:
        case OpType::kSet: {
          if (config_.onlySetIfMiss) {
            auto it = cache_->find(key);
            if (it != nullptr) {
              continue;
            }
          }
          auto lock = chainedItemAcquireUniqueLock(key);
          result = setKey(pid, stats, key, *(req.sizeBegin), req.ttlSecs,
                          req.admFeatureMap, req.itemValue);

          break;
        }
        case OpType::kLoneGet:
        case OpType::kGet: {
          ++stats.get;

          auto slock = chainedItemAcquireSharedLock(key);
          auto xlock = decltype(chainedItemAcquireUniqueLock(key)){};

          if (ticker_) {
            ticker_->updateTimeStamp(req.timestamp);
          }
          // TODO currently pure lookaside, we should
          // add a distribution over sequences of requests/access patterns
          // e.g. get-no-set and set-no-get
          cache_->recordAccess(key);
          auto it = cache_->find(key);
          if (it == nullptr) {
            ++stats.getMiss;
            result = OpResultType::kGetMiss;

            if (config_.enableLookaside) {
              // allocate and insert on miss
              // upgrade access privledges, (lock_upgrade is not
              // appropriate here)
              slock = {};
              // [PMOptimizer] pay the miss penalty with no lock held.
              // Clients are independent: a client that gets the same key
              // while this miss is in flight also misses, pays its own
              // penalty and does its own Set, whether it runs on this
              // thread or on another one.
              waitMissPenalty();
              xlock = chainedItemAcquireUniqueLock(key);
              setKey(pid, stats, key, *(req.sizeBegin), req.ttlSecs,
                     req.admFeatureMap, req.itemValue);
            }
          } else {
            result = OpResultType::kGetHit;
          }

          break;
        }
        case OpType::kDel: {
          ++stats.del;
          auto lock = chainedItemAcquireUniqueLock(key);
          auto res = cache_->remove(key);
          if (res == CacheT::RemoveRes::kNotFoundInRam) {
            ++stats.delNotFound;
          }
          break;
        }
        case OpType::kAddChained: {
          ++stats.get;
          auto lock = chainedItemAcquireUniqueLock(key);
          auto it = cache_->findToWrite(key);
          if (!it) {
            ++stats.getMiss;

            ++stats.set;
            it = cache_->allocate(pid, key, *(req.sizeBegin), req.ttlSecs);
            if (!it) {
              ++stats.setFailure;
              break;
            }
            populateItem(it);
            cache_->insertOrReplace(it);
          }
          XDCHECK(req.sizeBegin + 1 != req.sizeEnd);
          bool chainSuccessful = false;
          for (auto j = req.sizeBegin + 1; j != req.sizeEnd; j++) {
            ++stats.addChained;

            const auto size = *j;
            auto child = cache_->allocateChainedItem(it, size);
            if (!child) {
              ++stats.addChainedFailure;
              continue;
            }
            chainSuccessful = true;
            populateItem(child);
            cache_->addChainedItem(it, std::move(child));
          }
          if (chainSuccessful && cache_->consistencyCheckEnabled()) {
            cache_->trackChainChecksum(it);
          }
          break;
        }
        case OpType::kUpdate: {
          ++stats.get;
          ++stats.update;
          auto lock = chainedItemAcquireUniqueLock(key);
          if (ticker_) {
            ticker_->updateTimeStamp(req.timestamp);
          }
          auto it = cache_->findToWrite(key);
          if (it == nullptr) {
            ++stats.getMiss;
            ++stats.updateMiss;
            break;
          }
          cache_->updateItemRecordVersion(it);
          break;
        }
        case OpType::kCouldExist: {
          ++stats.couldExistOp;
          if (!cache_->couldExist(key)) {
            ++stats.couldExistOpFalse;
          }
          break;
        }
        default:
          throw std::runtime_error(
              folly::sformat("invalid operation generated: {}", (int)op));
          break;
        }

        lastRequestId = req.requestId;
        if (req.requestId) {
          // req might be deleted after calling notifyResult()
          wg_->notifyResult(*req.requestId, result);
        }
      } catch (const cachebench::EndOfTrace&) {
        break;
      }
    }
  }

  // inserts key into the cache if the admission policy also indicates the
  // key is worthy to be cached.
  //
  // @param pid         pool id to insert the key
  // @param stats       reference to the stats structure.
  // @param key         the key to be inserted
  // @param size        size of the cache value
  // @param ttlSecs     ttl for the value
  // @param featureMap  feature map for admission policy decisions.
  OpResultType setKey(
      PoolId pid,
      ThroughputStats& stats,
      const std::string_view key,
      size_t size,
      uint32_t ttlSecs,
      const std::unordered_map<std::string, std::string>& featureMap,
      const std::string& itemValue) {
    // check the admission policy first, and skip the set operation
    // if the policy returns false
    if (config_.admPolicy && !config_.admPolicy->accept(featureMap)) {
      return OpResultType::kSetSkip;
    }

    ++stats.set;
    auto it = cache_->allocate(pid, key, size, ttlSecs);
    if (it == nullptr) {
      ++stats.setFailure;
      return OpResultType::kSetFailure;
    } else {
      populateItem(it, itemValue);
      cache_->insertOrReplace(it);
      return OpResultType::kSetSuccess;
    }
  }

  // fetch a request from the workload generator for a particular pool
  // @param pid             the pool id chosen for the request.
  // @param gen             the thread local random number generator to be
  // fed
  //                        to the workload generator  for constructing the
  //                        request.
  // @param lastRequestId   optional information about the last request id
  // that
  //                        was given to this thread by the workload
  //                        generator. This is used to provide continuity by
  //                        some generator implementations.

  const Request& getReq(const PoolId& pid,
                        std::mt19937_64& gen,
                        std::optional<uint64_t>& lastRequestId) {
    while (true) {
      const Request& req(wg_->getReq(pid, gen, lastRequestId));
      if (config_.checkConsistency && cache_->isInvalidKey(req.key)) {
        continue;
      }
      // TODO: allow callback on nvm eviction instead of checking it
      // repeatedly.
      if (config_.checkNvmCacheWarmUp &&
          folly::Random::oneIn(kNvmCacheWarmUpCheckRate)) {
        checkNvmCacheWarmedUp(req.timestamp);
      }
      return req;
    }
  }

  void limitRate() {
    if (!rateLimiter_) {
      return;
    }
    rateLimiter_->consumeWithBorrowAndWait(1);
  }

  void checkNvmCacheWarmedUp(uint64_t requestTimestamp) {
    if (hasNvmCacheWarmedUp_) {
      // already notified, nothing to do
      return;
    }
    if (cache_->isNvmCacheDisabled()) {
      return;
    }
    const auto& policy = config_.nvmCacheWarmupCheckPolicy;
    if ((policy.requestTimestampThreshold > 0 &&
         requestTimestamp >= policy.requestTimestampThreshold) ||
        (policy.evictionCountThreshold > 0 &&
         cache_->getNvmEvictionRate() >= policy.evictionCountThreshold)) {
      wg_->setNvmCacheWarmedUp(requestTimestamp);
      XLOG(INFO) << "NVM cache has been warmed up";
      hasNvmCacheWarmedUp_ = true;
    }
  }

  const StressorConfig config_; // config for the stress run

  std::vector<ThroughputStats> throughputStats_; // thread local stats

  // [PMOptimizer] measurement window state
  folly::ThreadLocalPtr<MeasureThreadState> measureThread_;
  std::vector<MeasureSnapshot> measureSnaps_ =
      std::vector<MeasureSnapshot>(config_.numThreads);
  std::atomic<uint64_t> warmedThreads_{0};
  std::atomic<bool> measuring_{false};
  std::atomic<bool> measureStop_{false};
  std::chrono::steady_clock::time_point measureStart_{};

  std::unique_ptr<GeneratorBase> wg_; // workload generator

  // locks when using chained item and moving.
  std::array<folly::SharedMutex, 1024> locks_;

  // if locking is enabled.
  std::atomic<bool> lockEnabled_{false};

  // memorize rng to improve random performance
  folly::ThreadLocalPRNG rng;

  // string used for generating random payloads
  const std::string hardcodedString_;

  std::unique_ptr<CacheT> cache_;

  // Ticker that syncs the time according to trace timestamp.
  std::shared_ptr<TimeStampTicker> ticker_;

  // main stressor thread
  std::thread stressWorker_;

  // mutex to protect reading the timestamps.
  mutable std::mutex timeMutex_;

  // start time for the stress test
  std::chrono::time_point<std::chrono::system_clock> startTime_;

  // time when benchmark finished. This is set once the benchmark finishes
  std::chrono::time_point<std::chrono::system_clock> endTime_;

  // Token bucket used to limit the operations per second.
  std::unique_ptr<folly::BasicTokenBucket<>> rateLimiter_;

  // Whether flash cache has been warmed up
  bool hasNvmCacheWarmedUp_{false};
};
} // namespace cachebench
} // namespace cachelib
} // namespace facebook
