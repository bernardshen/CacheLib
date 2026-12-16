/*
 * [PMOptimizer] ShardedReplayGenerator
 *
 * Replays a KV trace that was pre-sharded offline into one binary file per
 * stressor thread (see PMOptimizer cache/scripts/shard_kv_trace.py).
 *
 * Sharding is by position in the trace (round robin, as Ditto does): rows
 * that stand for several operations (op_count) are expanded first, then the
 * i-th operation goes to shard i % n. One record is one GET. All shards have
 * the same size and every thread sees a uniform sample of the whole trace, so
 * threads that issued the same number of requests are at the same position
 * in the trace. Requests of one key are spread over all threads: there is no
 * per-key order across threads, and two threads can miss on the same key at
 * the same time.
 *
 * Why not the existing generators: KVReplayGenerator parses CSV in a single
 * thread, which caps replay at ~1-2M req/s, and shards by key hash, which
 * gives threads unequal load when hot keys exist. BinaryKVReplayGenerator is
 * fast but keeps one shared Request per thread, so it does not work with
 * several logical clients per thread.
 *
 * Each getReq() returns an object owned by the caller until notifyResult()
 * (same ownership model as KVReplayGenerator), so it works with
 * numClientsPerThread > 1.
 *
 * Threads do not wait for each other while they replay (closed loop, as in
 * Ditto): every thread goes as fast as it can. They start a measurement
 * window at the same position (the warm-up barrier in CacheStressor stops
 * each thread after the same number of requests), and drift apart afterwards
 * only by the difference in their speeds. Pin the threads to cores of the
 * same type, otherwise this drift is large.
 *
 * With repeatTraceReplay, a shard starts over from its first record when it
 * reaches the end.
 *
 * File format (little endian):
 *   uint64 magic = kMagic; uint64 numRecords; then numRecords x Record.
 * File names: <traceFileName>.shard<i>of<n>.bin, n must equal numThreads.
 * Files with the v1 magic ("PMOSHRD1": sharded by key hash, with op_count)
 * are rejected.
 */
#pragma once

#include <fcntl.h>
#include <folly/Conv.h>
#include <folly/ThreadLocal.h>
#include <folly/logging/xlog.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <unordered_set>
#include <vector>

#include "cachelib/cachebench/util/Exceptions.h"
#include "cachelib/cachebench/workload/GeneratorBase.h"
#include "cachelib/cachebench/workload/KVReplayGenerator.h"

namespace facebook {
namespace cachelib {
namespace cachebench {

class ShardedReplayGenerator : public GeneratorBase {
 public:
  static constexpr uint64_t kMagic = 0x504d4f5348524432ULL; // "PMOSHRD2"

#pragma pack(push, 1)
  struct Record {
    uint64_t key;
    uint32_t valueSize;
    uint16_t keySize;
    uint16_t unused; // reserved, written as 0
  };
#pragma pack(pop)
  static_assert(sizeof(Record) == 16);

  explicit ShardedReplayGenerator(const StressorConfig& config)
      : numShards_(config.numThreads), repeat_(config.repeatTraceReplay) {
    if (config.traceFileName.empty()) {
      throw std::invalid_argument("sharded-replay needs traceFileName");
    }
    if (config.checkConsistency &&
        (numShards_ != 1 || config.numClientsPerThread != 1 ||
         config.measureSec != 0 || config.maxInconsistencyCount != 1)) {
      throw std::invalid_argument(
          "Consistency replay requires one client, fixed ops and fail-fast");
    }
    // Fixed-prefix checks touch only a small fraction of the trace.
    const bool populate = config.measureSec > 0 || config.repeatTraceReplay;
    for (uint32_t i = 0; i < numShards_; ++i) {
      auto path = folly::sformat(
          "{}.shard{}of{}.bin", config.traceFileName, i, numShards_);
      shards_.emplace_back(std::make_unique<Shard>(path, populate));
    }
    if (config.checkConsistency) {
      // ValueTracker keeps a history per distinct key. Only index the prefix
      // we actually replay, and stop at the first error (no skipped keys).
      const auto& shard = *shards_.front();
      std::unordered_set<std::string> seen;
      for (uint64_t i = 0; i < std::min(config.numOps, shard.numRecords); ++i) {
        auto key = replayKey(shard.records[i]);
        if (seen.insert(key).second) {
          keys_.push_back(std::move(key));
        }
      }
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
    // The fibers of one thread share this shard. Nothing in getReq yields, so
    // the check and the read below are atomic with respect to them.
    if (s.next >= s.numRecords) {
      if (!repeat_ || s.numRecords == 0) {
        throw EndOfTrace("sharded-replay: end of shard");
      }
      s.next = 0;
    }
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
    return w.release()->req_;
  }

  void notifyResult(uint64_t requestId, OpResultType) override {
    // one record is one request: just release it
    std::unique_ptr<ReqWrapper> w(reinterpret_cast<ReqWrapper*>(requestId));
  }

  const std::vector<std::string>& getAllKeys() const override {
    return keys_;
  }

 private:
  static std::string replayKey(const Record& rec) {
    // Mirror getReq without changing the measured hot path.
    std::string key = folly::to<std::string>(rec.key);
    size_t keySize = std::min<size_t>(std::max<size_t>(rec.keySize, key.size()),
                                      256);
    key.resize(keySize, '0');
    return key;
  }

  // One per stressor thread. Cache-line aligned: `next` is written on every
  // request, and two shards must not share a line.
  struct alignas(64) Shard {
    Shard(const std::string& path, bool populate) {
      int fd = open(path.c_str(), O_RDONLY);
      if (fd < 0) {
        throw std::invalid_argument("cannot open shard file " + path);
      }
      struct stat st;
      fstat(fd, &st);
      bytes = static_cast<size_t>(st.st_size);
      const int flags = MAP_PRIVATE | (populate ? MAP_POPULATE : 0);
      base = mmap(nullptr, bytes, PROT_READ, flags, fd, 0);
      close(fd);
      if (base == MAP_FAILED) {
        throw std::runtime_error("mmap failed for " + path);
      }
      auto* hdr = static_cast<const uint64_t*>(base);
      if (hdr[0] != kMagic) {
        throw std::invalid_argument("bad magic in " + path +
                                    " (re-shard with shard_kv_trace.py)");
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
    uint64_t next{0}; // index of the next record in this shard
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

  const uint32_t numShards_;
  const bool repeat_;
  std::vector<std::unique_ptr<Shard>> shards_;
  std::atomic<uint32_t> nextIdx_{0};
  folly::ThreadLocalPtr<uint32_t> shardIdx_;
  std::vector<std::string> keys_;
};

} // namespace cachebench
} // namespace cachelib
} // namespace facebook
