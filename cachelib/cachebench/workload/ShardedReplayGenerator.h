/*
 * [PMOptimizer] ShardedReplayGenerator
 *
 * Replays a KV trace that was pre-sharded offline by key hash into one binary
 * file per stressor thread (see PMOptimizer cache/scripts/shard_kv_trace.py).
 *
 * Why: KVReplayGenerator parses CSV in a single thread, which caps replay at
 * ~1-2M req/s; BinaryKVReplayGenerator is fast but splits requests by position
 * (not by key) and keeps one shared Request per thread, so it neither keeps
 * per-key order nor works with several logical clients per thread.
 *
 * Here each stressor thread reads its own shard, so all requests of a key go
 * to the same thread in trace order, and each getReq() returns an object owned
 * by the caller until notifyResult() (same ownership model as
 * KVReplayGenerator), so it works with numClientsPerThread > 1.
 *
 * To keep threads roughly in step (as KVReplayGenerator's bounded queues do),
 * a thread that is more than `kMaxSkew` requests ahead of the slowest running
 * thread waits. Threads paused at the warm-up barrier (markPaused) and
 * finished threads are not waited for. Progress is counted from the last time
 * the thread left the barrier, because after warm-up the threads stop at the
 * same number of operations, not at the same number of records.
 *
 * With repeatTraceReplay, a shard starts over from its first record when it
 * reaches the end.
 *
 * File format (little endian):
 *   uint64 magic = kMagic; uint64 numRecords; then numRecords x Record.
 * File names: <traceFileName>.shard<i>of<n>.bin, n must equal numThreads.
 */
#pragma once

#include <fcntl.h>
#include <folly/Conv.h>
#include <folly/ThreadLocal.h>
#include <folly/fibers/FiberManager.h>
#include <folly/logging/xlog.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <limits>
#include <memory>
#include <queue>
#include <thread>
#include <vector>

#include "cachelib/cachebench/util/Exceptions.h"
#include "cachelib/cachebench/workload/GeneratorBase.h"
#include "cachelib/cachebench/workload/KVReplayGenerator.h"

namespace facebook {
namespace cachelib {
namespace cachebench {

class ShardedReplayGenerator : public GeneratorBase {
 public:
  static constexpr uint64_t kMagic = 0x504d4f5348524431ULL; // "PMOSHRD1"
  static constexpr uint64_t kMaxSkew = 100000;
  static constexpr uint64_t kPublishEvery = 1024;

#pragma pack(push, 1)
  struct Record {
    uint64_t key;
    uint32_t valueSize;
    uint16_t keySize;
    uint16_t opCount;
  };
#pragma pack(pop)
  static_assert(sizeof(Record) == 16);

  explicit ShardedReplayGenerator(const StressorConfig& config)
      : numShards_(config.numThreads), repeat_(config.repeatTraceReplay) {
    if (config.traceFileName.empty()) {
      throw std::invalid_argument("sharded-replay needs traceFileName");
    }
    for (uint32_t i = 0; i < numShards_; ++i) {
      auto path = folly::sformat(
          "{}.shard{}of{}.bin", config.traceFileName, i, numShards_);
      shards_.emplace_back(std::make_unique<Shard>(path));
    }
    uint64_t total = 0;
    for (auto& s : shards_) {
      total += s->numRecords;
    }
    XLOGF(INFO, "ShardedReplayGenerator: {} shards, {} records", numShards_,
          total);
  }

  ~ShardedReplayGenerator() override = default;

  const Request& getReq(uint8_t,
                        std::mt19937_64&,
                        std::optional<uint64_t>) override {
    auto& s = getShard();
    if (!s.resubmit.empty()) {
      auto* w = s.resubmit.front().release();
      s.resubmit.pop();
      return w->req_;
    }
    if (s.next >= s.numRecords) {
      if (!repeat_ || s.numRecords == 0) {
        throw EndOfTrace("sharded-replay: end of shard");
      }
      s.next = 0;
    }
    if (s.consumed % kPublishEvery == 0) {
      if (!s.paused) {
        s.progress.store(s.consumed - s.windowBase, std::memory_order_relaxed);
      }
      waitForSlowest(s);
    }
    ++s.consumed;
    const Record& rec = s.records[s.next++];
    auto w = std::make_unique<ReqWrapper>();
    // Same key string as KVReplayGenerator: the trace key, padded with '0'
    // to the original key size (at most 256).
    std::string key = folly::to<std::string>(rec.key);
    size_t keySize = std::min<size_t>(std::max<size_t>(rec.keySize, key.size()),
                                      256);
    key.resize(keySize, '0');
    w->updateKey(key);
    w->sizes_[0] = rec.valueSize;
    w->req_.setOp(OpType::kGet);
    w->repeats_ = rec.opCount == 0 ? 1 : rec.opCount;
    return w.release()->req_;
  }

  void notifyResult(uint64_t requestId, OpResultType) override {
    std::unique_ptr<ReqWrapper> w(reinterpret_cast<ReqWrapper*>(requestId));
    if (--w->repeats_ == 0) {
      return;
    }
    getShard().resubmit.emplace(std::move(w));
  }

  void markFinish() override {
    auto& s = getShard();
    s.finished = true;
    s.progress.store(std::numeric_limits<uint64_t>::max(),
                     std::memory_order_relaxed);
  }

  void markPaused(bool paused) override {
    auto& s = getShard();
    if (s.finished) {
      return;
    }
    s.paused = paused;
    if (!paused) {
      s.windowBase = s.consumed;
    }
    s.progress.store(paused ? std::numeric_limits<uint64_t>::max() : 0,
                     std::memory_order_relaxed);
  }

  const std::vector<std::string>& getAllKeys() const override {
    throw std::logic_error("sharded-replay has no key list");
  }

 private:
  struct Shard {
    explicit Shard(const std::string& path) {
      int fd = open(path.c_str(), O_RDONLY);
      if (fd < 0) {
        throw std::invalid_argument("cannot open shard file " + path);
      }
      struct stat st;
      fstat(fd, &st);
      bytes = static_cast<size_t>(st.st_size);
      base = mmap(nullptr, bytes, PROT_READ, MAP_PRIVATE | MAP_POPULATE, fd, 0);
      close(fd);
      if (base == MAP_FAILED) {
        throw std::runtime_error("mmap failed for " + path);
      }
      auto* hdr = static_cast<const uint64_t*>(base);
      if (hdr[0] != kMagic) {
        throw std::invalid_argument("bad magic in " + path);
      }
      numRecords = hdr[1];
      if (16 + numRecords * sizeof(Record) > bytes) {
        throw std::invalid_argument("truncated shard " + path);
      }
      records = reinterpret_cast<const Record*>(
          static_cast<const char*>(base) + 16);
    }
    ~Shard() { munmap(base, bytes); }

    void* base{nullptr};
    size_t bytes{0};
    const Record* records{nullptr};
    uint64_t numRecords{0};
    uint64_t next{0};     // index of the next record in this shard
    uint64_t consumed{0}; // records consumed so far, including wrap-arounds
    uint64_t windowBase{0}; // `consumed` when the thread last left the barrier
    bool paused{false};
    bool finished{false};
    std::queue<std::unique_ptr<ReqWrapper>> resubmit;
    // requests consumed so far; max() once the thread has finished
    alignas(64) std::atomic<uint64_t> progress{0};
  };

  Shard& getShard() {
    if (!shardIdx_.get()) {
      auto idx = nextIdx_.fetch_add(1);
      if (idx >= numShards_) {
        throw std::runtime_error("more stressor threads than shards");
      }
      shardIdx_.reset(new uint32_t(idx));
    }
    return *shards_[*shardIdx_];
  }

  // Wait while this shard is more than kMaxSkew requests ahead of the slowest
  // shard that is still running.
  void waitForSlowest(Shard& me) {
    const bool onFiber = folly::fibers::onFiber();
    while (true) {
      uint64_t slowest = std::numeric_limits<uint64_t>::max();
      for (auto& s : shards_) {
        slowest = std::min(slowest, s->progress.load(std::memory_order_relaxed));
      }
      if (slowest == std::numeric_limits<uint64_t>::max() ||
          me.consumed - me.windowBase <= slowest + kMaxSkew) {
        return;
      }
      if (onFiber) {
        folly::fibers::yield();
      } else {
        std::this_thread::yield();
      }
    }
  }

  const uint32_t numShards_;
  const bool repeat_;
  std::vector<std::unique_ptr<Shard>> shards_;
  std::atomic<uint32_t> nextIdx_{0};
  folly::ThreadLocalPtr<uint32_t> shardIdx_;
};

} // namespace cachebench
} // namespace cachelib
} // namespace facebook
