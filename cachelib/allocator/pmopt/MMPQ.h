/*
 * [PMOptimizer] MMPQ: an eviction container with the policy separated from
 * the mechanism.
 *
 * Mechanism (this file): K binary heaps, each ordered by a per-object
 * priority; one lock per container; a ghost set that remembers key hashes of
 * evicted objects. It implements CacheLib's MMContainer interface.
 *
 * Policy (template parameter, see policy/*.h): decides the priority of an
 * object when it is inserted or accessed, which queue to evict from, and
 * whether the minimum object of that queue is evicted or kept with a new
 * priority. The policy never touches the data structures.
 *
 * Per-object metadata lives in Hook (in the item header, so it is part of
 * the cache memory); the heap arrays and the ghost set are allocated on the
 * heap, like the native containers' ghost sets and frequency sketches.
 *
 * See PMOptimizer cache/src/mmpq/DESIGN.md.
 */
#pragma once

#include <folly/Range.h>
#include <folly/hash/Hash.h>
#include <folly/lang/Aligned.h>
#include <folly/synchronization/DistributedMutex.h>

#include <array>
#include <atomic>
#include <cstdint>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include "cachelib/allocator/Cache.h"
#include "cachelib/allocator/CacheStats.h"
#include "cachelib/allocator/Util.h"
#include "cachelib/allocator/memory/serialize/gen-cpp2/objects_types.h"
#include "cachelib/allocator/pmopt/PQPolicy.h"
#include "cachelib/common/CompilerUtils.h"
#include "cachelib/common/FIFOConcurrentHashSet.h"

namespace facebook::cachelib {

template <class Policy>
class MMPQ {
 public:
  // unique identifier per MMType; each policy declares its own
  static const int kId;

  // Per-object metadata: 12 bytes, the same as the native DList hook, so an
  // item has the same size in both implementations. The priority itself is
  // kept in the heap slot, not here.
  template <typename T>
  struct CACHELIB_PACKED_ATTR Hook {
    using Time = uint32_t;
    using CompressedPtrType = typename T::CompressedPtrType;
    using PtrCompressor = typename T::PtrCompressor;

    static constexpr uint32_t kIdxBits = 28;
    static constexpr uint32_t kIdxMask = (1u << kIdxBits) - 1;
    static constexpr uint32_t kNoIdx = kIdxMask;

    Time getUpdateTime() const noexcept { return updateTime_; }
    void setUpdateTime(Time t) noexcept { updateTime_ = t; }

    uint8_t qid() const noexcept { return static_cast<uint8_t>(slot_ >> kIdxBits); }
    uint32_t idx() const noexcept { return slot_ & kIdxMask; }
    void set(uint8_t q, uint32_t i) noexcept {
      slot_ = (static_cast<uint32_t>(q) << kIdxBits) | (i & kIdxMask);
    }
    void setIdx(uint32_t i) noexcept { set(qid(), i); }

    uint32_t slot_{kNoIdx}; // queue id (top 4 bits) and index in its heap
    Time updateTime_{0};    // seconds; CacheItem::getLastAccessTime reads it
    uint32_t state_{0};     // owned by the policy
  };

  // We never persist or attach an MMPQ cache; reuse MMLru's thrift types so
  // CacheAllocator compiles.
  using SerializationType = serialization::MMLruObject;
  using SerializationConfigType = serialization::MMLruConfig;
  using SerializationTypeContainer = serialization::MMLruCollection;

  enum LruType { Main = 0, Tiny = 1, NumTypes };

  struct Config {
    using PolicyConfig = typename Policy::Config;

    explicit Config(SerializationConfigType) {
      throw std::logic_error("MMPQ cannot be restored from a saved state");
    }
    Config() = default;
    Config(PolicyConfig p, bool updOnW, bool updOnR)
        : policy(std::move(p)), updateOnWrite(updOnW), updateOnRead(updOnR) {}
    Config(const Config&) = default;
    Config(Config&&) = default;
    Config& operator=(const Config&) = default;
    Config& operator=(Config&&) = default;

    template <typename... Args>
    void addExtraConfig(Args...) {}

    PolicyConfig policy{};
    bool updateOnWrite{false};
    bool updateOnRead{true};
    // allocation class of the container; set by CacheAllocator
    uint32_t classId{0};
  };

  template <typename T, Hook<T> T::*HookPtr>
  struct Container {
   private:
    using Mutex = folly::DistributedMutex;
    using LockHolder = std::unique_lock<Mutex>;
    using PtrCompressor = typename T::PtrCompressor;
    using CompressedPtrType = typename T::CompressedPtrType;
    using Time = typename Hook<T>::Time;
    using RefFlags = typename T::Flags;

    static constexpr int K = Policy::kNumQueues;
    static_assert(K >= 1 && K <= 16, "MMPQ supports 1 to 16 queues");

    // One heap entry. The priority is duplicated here so that heap
    // comparisons do not touch the items.
    struct Slot {
      double prio;
      CompressedPtrType ptr;
    };

   public:
    // What the policy sees of one object.
    class Obj {
     public:
      Obj(T& n, Container& c) noexcept : n_(n), c_(c) {}

      uint64_t hash64() const noexcept {
        return folly::hasher<folly::StringPiece>()(n_.getKey());
      }
      uint32_t hash32() const noexcept {
        return static_cast<uint32_t>(hash64());
      }
      uint32_t size() const noexcept { return n_.getSize(); }
      uint8_t qid() const noexcept { return hook().qid(); }
      // current priority; only meaningful under the container lock
      pmopt::Prio prio() const noexcept {
        return {hook().qid(), c_.heaps_[hook().qid()][hook().idx()].prio};
      }
      // 4 bytes owned by the policy; write it only under the container lock
      uint32_t state() const noexcept { return hook().state_; }
      void setState(uint32_t v) noexcept { hook().state_ = v; }
      // seconds of the last insert or priority update
      uint32_t updateTime() const noexcept { return hook().updateTime_; }

      // One access bit and a 2-bit saturating frequency, kept in the item's
      // atomic flag word so a policy can update them without the lock.
      bool accessed() const noexcept {
        return n_.template isFlagSet<RefFlags::kMMFlag0>();
      }
      void markAccessed() noexcept { n_.template setFlag<RefFlags::kMMFlag0>(); }
      void unmarkAccessed() noexcept {
        n_.template unSetFlag<RefFlags::kMMFlag0>();
      }
      int freq() const noexcept {
        return (n_.template isFlagSet<RefFlags::kMMFlag1>() ? 1 : 0) |
               (n_.template isFlagSet<RefFlags::kMMFlag2>() ? 2 : 0);
      }
      void setFreq(int v) noexcept {
        if (v & 1) {
          n_.template setFlag<RefFlags::kMMFlag1>();
        } else {
          n_.template unSetFlag<RefFlags::kMMFlag1>();
        }
        if (v & 2) {
          n_.template setFlag<RefFlags::kMMFlag2>();
        } else {
          n_.template unSetFlag<RefFlags::kMMFlag2>();
        }
      }
      void incFreq() noexcept {
        const int v = freq();
        if (v < 3) {
          setFreq(v + 1);
        }
      }
      void decFreq() noexcept {
        const int v = freq();
        if (v > 0) {
          setFreq(v - 1);
        }
      }
      void resetFreq() noexcept { setFreq(0); }

      // approximate (relaxed) size of a queue; safe without the lock
      size_t queueSize(uint8_t q) const noexcept {
        return c_.qsize_[q].load(std::memory_order_relaxed);
      }

      T& node() noexcept { return n_; }

     private:
      Hook<T>& hook() const noexcept { return n_.*HookPtr; }
      T& n_;
      Container& c_;
    };

    // What the policy sees of the queues. Only valid under the lock.
    class Queues {
     public:
      explicit Queues(Container& c) noexcept : c_(c) {}
      size_t size(uint8_t q) const noexcept { return c_.heaps_[q].size(); }
      size_t total() const noexcept { return c_.totalLocked(); }
      // the object that would be evicted next from queue q
      std::optional<Obj> min(uint8_t q) const noexcept {
        T* n = c_.topLocked(q);
        if (n == nullptr) {
          return std::nullopt;
        }
        return Obj(*n, c_);
      }
      // smallest priority in queue q (only if non-empty)
      double minPrio(uint8_t q) const noexcept { return c_.heaps_[q][0].prio; }
      // change an object's priority or move it to another queue
      void move(Obj& o, pmopt::Prio p) noexcept {
        c_.reprioLocked(o.node(), p);
      }

     private:
      Container& c_;
    };

    Container() = delete;
    Container(Config c, PtrCompressor compressor)
        : compressor_(std::move(compressor)),
          config_(std::move(c)),
          policy_(config_.policy, config_.classId) {
      for (auto& s : qsize_) {
        s.store(0, std::memory_order_relaxed);
      }
    }
    Container(serialization::MMLruObject, PtrCompressor compressor)
        : compressor_(std::move(compressor)),
          config_(),
          policy_(config_.policy, 0) {
      throw std::logic_error("MMPQ cannot be restored from a saved state");
    }
    Container(const Container&) = delete;
    Container& operator=(const Container&) = delete;

    // Iterates over eviction candidates while holding the container lock.
    // `++` skips the current candidate (CacheAllocator could not evict it);
    // skipped candidates are taken out of their heap and put back when the
    // iterator is destroyed, so the next candidate is the next minimum.
    class LockedIterator {
     public:
      LockedIterator(const LockedIterator&) = delete;
      LockedIterator& operator=(const LockedIterator&) = delete;
      LockedIterator(LockedIterator&& o) noexcept
          : l_(std::move(o.l_)),
            c_(o.c_),
            cur_(o.cur_),
            curToGhost_(o.curToGhost_),
            aside_(std::move(o.aside_)) {
        o.cur_ = nullptr;
        o.aside_.clear();
      }
      ~LockedIterator() { destroy(); }

      explicit operator bool() const noexcept { return cur_ != nullptr; }
      T* get() const noexcept { return cur_; }
      T& operator*() const noexcept { return *cur_; }
      T* operator->() const noexcept { return cur_; }

      LockedIterator& operator++() noexcept {
        if (cur_ != nullptr) {
          aside_.push_back({cur_, Obj(*cur_, *c_).prio()});
          c_->eraseLocked(*cur_);
          cur_ = c_->nextCandidateLocked(curToGhost_);
        }
        return *this;
      }
      LockedIterator& operator--() {
        throw std::invalid_argument(
            "Decrementing eviction iterator is not supported");
      }

      void destroy() {
        if (l_.owns_lock()) {
          c_->restoreLocked(aside_);
          aside_.clear();
          cur_ = nullptr;
          l_.unlock();
        }
      }

      void resetToBegin() {
        if (!l_.owns_lock()) {
          l_.lock();
        }
        c_->restoreLocked(aside_);
        aside_.clear();
        cur_ = c_->nextCandidateLocked(curToGhost_);
      }

     private:
      LockedIterator(LockHolder l, Container& c) noexcept
          : l_(std::move(l)), c_(&c) {
        cur_ = c_->nextCandidateLocked(curToGhost_);
      }

      friend Container<T, HookPtr>;

      LockHolder l_;
      Container* c_;
      T* cur_{nullptr};
      bool curToGhost_{false};
      std::vector<std::pair<T*, pmopt::Prio>> aside_;
    };

    // Records an access. The policy decides, without the lock, whether the
    // priority changes; only then is the lock taken. The `qid` of the Prio
    // that onAccess returns is ignored (see below).
    bool recordAccess(T& node, AccessMode mode) noexcept {
      if ((mode == AccessMode::kWrite && !config_.updateOnWrite) ||
          (mode == AccessMode::kRead && !config_.updateOnRead)) {
        return false;
      }
      if (!node.isInMMContainer()) {
        return false;
      }
      Obj o(node, *this);
      std::optional<pmopt::Prio> p = policy_.onAccess(o);
      if (!p.has_value()) {
        return true;
      }
      const auto now = static_cast<Time>(util::getCurrentTimeSec());
      LockHolder l(*mutex_);
      if (!node.isInMMContainer()) {
        return false;
      }
      if constexpr (requires { policy_.onAccessLocked(o); }) {
        policy_.onAccessLocked(o);
      }
      // A hit changes the rank inside the queue, never the queue: onAccess ran
      // without the lock, and the object may have been moved to another queue
      // since (by an insert or an eviction on another thread). Only the `inq`
      // of the policy's answer is used; the queue is the current one.
      reprioLocked(node, pmopt::Prio{(node.*HookPtr).qid(), p->inq});
      (node.*HookPtr).updateTime_ = now;
      return true;
    }

    // Adds a node. Returns false if it was already in the container.
    bool add(T& node) noexcept {
      const auto now = static_cast<Time>(util::getCurrentTimeSec());
      bool ghostHit = false;
      if constexpr (Policy::kUsesGhost) {
        ghostHit = ghost_.contains(Obj(node, *this).hash32());
      }
      LockHolder l(*mutex_);
      if (node.isInMMContainer()) {
        return false;
      }
      Obj o(node, *this);
      (node.*HookPtr).state_ = 0;
      o.resetFreq();
      o.unmarkAccessed();
      const pmopt::Prio p = policy_.onInsert(o, ghostHit);
      pushLocked(node, p);
      node.markInMMContainer();
      (node.*HookPtr).updateTime_ = now;
      if constexpr (requires(Queues& qv) { policy_.afterInsert(o, qv); }) {
        Queues qv(*this);
        policy_.afterInsert(o, qv);
      }
      return true;
    }

    // Removes a node that is not being evicted (delete, replace, ...).
    bool remove(T& node) noexcept {
      bool toGhost = false;
      uint32_t h = 0;
      {
        LockHolder l(*mutex_);
        if (!node.isInMMContainer()) {
          return false;
        }
        Obj o(node, *this);
        if constexpr (Policy::kUsesGhost) {
          if constexpr (requires { policy_.ghostOnRemove(o); }) {
            toGhost = policy_.ghostOnRemove(o);
            h = o.hash32();
          }
        }
        eraseLocked(node);
        node.unmarkInMMContainer();
      }
      if constexpr (Policy::kUsesGhost) {
        if (toGhost) {
          ghost_.insert(h);
        }
      }
      return true;
    }

    // Evicts the iterator's current candidate and advances to the next one.
    void remove(LockedIterator& it) noexcept {
      T& node = *it;
      XDCHECK(node.isInMMContainer());
      const bool toGhost = it.curToGhost_;
      uint32_t h = 0;
      if constexpr (Policy::kUsesGhost) {
        if (toGhost) {
          h = Obj(node, *this).hash32();
        }
      }
      eraseLocked(node);
      node.unmarkInMMContainer();
      if constexpr (Policy::kUsesGhost) {
        if (toGhost) {
          ghost_.insert(h);
        }
      }
      it.cur_ = nextCandidateLocked(it.curToGhost_);
    }

    // Replaces oldNode by newNode at the same position (slab release).
    bool replace(T& oldNode, T& newNode) noexcept {
      LockHolder l(*mutex_);
      if (!oldNode.isInMMContainer() || newNode.isInMMContainer()) {
        return false;
      }
      auto& oh = oldNode.*HookPtr;
      auto& nh = newNode.*HookPtr;
      nh.slot_ = oh.slot_;
      nh.state_ = oh.state_;
      nh.updateTime_ = oh.updateTime_;
      heaps_[nh.qid()][nh.idx()].ptr = compressor_.compress(&newNode);
      Obj on(oldNode, *this), nn(newNode, *this);
      nn.setFreq(on.freq());
      if (on.accessed()) {
        nn.markAccessed();
      } else {
        nn.unmarkAccessed();
      }
      oldNode.unmarkInMMContainer();
      newNode.markInMMContainer();
      return true;
    }

    LockedIterator getEvictionIterator() noexcept {
      LockHolder l(*mutex_);
      if constexpr (Policy::kUsesGhost) {
        maybeResizeGhostLocked();
      }
      return LockedIterator{std::move(l), *this};
    }

    template <typename F>
    void withEvictionIterator(F&& fun) {
      fun(getEvictionIterator());
    }

    template <typename F>
    void withContainerLock(F&& fun) {
      LockHolder l(*mutex_);
      fun();
    }

    Config getConfig() const {
      LockHolder l(*mutex_);
      return config_;
    }

    // CacheAllocator calls this once right after construction (with the
    // class id filled in) and on pool reconfiguration. The policy is rebuilt
    // only while the container is still empty, so its state survives.
    void setConfig(const Config& c) {
      LockHolder l(*mutex_);
      config_ = c;
      if (totalLocked() == 0) {
        policy_ = Policy(config_.policy, config_.classId);
      }
    }

    bool isEmpty() const noexcept { return size() == 0; }

    size_t size() const noexcept {
      size_t s = 0;
      for (const auto& q : qsize_) {
        s += q.load(std::memory_order_relaxed);
      }
      return s;
    }

    EvictionAgeStat getEvictionAgeStat(uint64_t) const noexcept {
      return EvictionAgeStat{};
    }

    serialization::MMLruObject saveState() const noexcept {
      return serialization::MMLruObject{};
    }

    MMContainerStat getStats() const noexcept {
      return {size(), 0, 0, 0, 0, 0, 0};
    }

    static LruType getLruType(const T& node) noexcept {
      return (node.*HookPtr).qid() == 1 ? LruType::Tiny : LruType::Main;
    }

    const Policy& policy() const noexcept { return policy_; }

   private:
    // ---- heap operations, all under the lock ----
    T* ptrOf(const Slot& s) const noexcept {
      return compressor_.unCompress(s.ptr);
    }
    static Hook<T>& hookOf(T& n) noexcept { return n.*HookPtr; }

    size_t totalLocked() const noexcept {
      size_t s = 0;
      for (const auto& h : heaps_) {
        s += h.size();
      }
      return s;
    }

    T* topLocked(uint8_t q) const noexcept {
      return heaps_[q].empty() ? nullptr : ptrOf(heaps_[q][0]);
    }

    void siftUp(uint8_t q, uint32_t i) noexcept {
      auto& h = heaps_[q];
      const Slot s = h[i];
      while (i > 0) {
        const uint32_t p = (i - 1) / 2;
        if (!(s.prio < h[p].prio)) {
          break;
        }
        h[i] = h[p];
        hookOf(*ptrOf(h[i])).setIdx(i);
        i = p;
      }
      h[i] = s;
      hookOf(*ptrOf(s)).setIdx(i);
    }

    void siftDown(uint8_t q, uint32_t i) noexcept {
      auto& h = heaps_[q];
      const uint32_t n = static_cast<uint32_t>(h.size());
      const Slot s = h[i];
      for (;;) {
        const uint32_t l = 2 * i + 1;
        if (l >= n) {
          break;
        }
        uint32_t c = l;
        if (l + 1 < n && h[l + 1].prio < h[l].prio) {
          c = l + 1;
        }
        if (!(h[c].prio < s.prio)) {
          break;
        }
        h[i] = h[c];
        hookOf(*ptrOf(h[i])).setIdx(i);
        i = c;
      }
      h[i] = s;
      hookOf(*ptrOf(s)).setIdx(i);
    }

    void pushLocked(T& n, pmopt::Prio p) noexcept {
      auto& h = heaps_[p.qid];
      hookOf(n).set(p.qid, static_cast<uint32_t>(h.size()));
      h.push_back(Slot{p.inq, compressor_.compress(&n)});
      qsize_[p.qid].fetch_add(1, std::memory_order_relaxed);
      siftUp(p.qid, static_cast<uint32_t>(h.size() - 1));
    }

    void eraseLocked(T& n) noexcept {
      auto& hk = hookOf(n);
      const uint8_t q = hk.qid();
      const uint32_t i = hk.idx();
      auto& h = heaps_[q];
      XDCHECK_LT(i, h.size());
      const Slot last = h.back();
      h.pop_back();
      qsize_[q].fetch_sub(1, std::memory_order_relaxed);
      hk.setIdx(Hook<T>::kNoIdx);
      if (i < h.size()) {
        h[i] = last;
        hookOf(*ptrOf(last)).setIdx(i);
        if (i > 0 && h[i].prio < h[(i - 1) / 2].prio) {
          siftUp(q, i);
        } else {
          siftDown(q, i);
        }
      }
    }

    void reprioLocked(T& n, pmopt::Prio p) noexcept {
      auto& hk = hookOf(n);
      if (p.qid != hk.qid()) {
        eraseLocked(n);
        pushLocked(n, p);
        return;
      }
      const uint8_t q = hk.qid();
      const uint32_t i = hk.idx();
      const double old = heaps_[q][i].prio;
      heaps_[q][i].prio = p.inq;
      if (p.inq < old) {
        siftUp(q, i);
      } else {
        siftDown(q, i);
      }
    }

    void restoreLocked(std::vector<std::pair<T*, pmopt::Prio>>& aside) noexcept {
      for (auto& [n, p] : aside) {
        pushLocked(*n, p);
      }
    }

    // Asks the policy which queue to evict from and whether its minimum is
    // evicted or kept, until it names a victim. `toGhost` is the policy's
    // choice for that victim.
    T* nextCandidateLocked(bool& toGhost) noexcept {
      Queues qv(*this);
      // a policy that keeps everything must still terminate
      size_t budget = 2 * totalLocked() + K + 8;
      while (budget-- > 0) {
        if (totalLocked() == 0) {
          return nullptr;
        }
        const uint8_t q = policy_.chooseQueue(qv);
        T* n = q < K ? topLocked(q) : nullptr;
        for (int i = 0; n == nullptr && i < K; ++i) {
          n = topLocked(static_cast<uint8_t>(i));
        }
        Obj o(*n, *this);
        const pmopt::Decision d = policy_.onEvict(o, qv);
        if (d.keep) {
          reprioLocked(*n, d.prio);
          continue;
        }
        toGhost = d.toGhost;
        return n;
      }
      for (int i = 0; i < K; ++i) {
        if (T* n = topLocked(static_cast<uint8_t>(i))) {
          toGhost = false;
          return n;
        }
      }
      return nullptr;
    }

    // Like the native S3-FIFO: the ghost set is sized from the number of
    // cached objects, and only re-sized (at eviction time) once that number
    // has doubled or halved.
    void maybeResizeGhostLocked() noexcept {
      if constexpr (Policy::kUsesGhost) {
        const size_t n = totalLocked();
        if (n >= 2 * ghostCap_ || n <= ghostCap_ / 2) {
          ghost_.resize(policy_.ghostCapacity(n));
          ghostCap_ = n;
        }
      }
    }

    const PtrCompressor compressor_;
    Config config_;
    Policy policy_;

    mutable folly::cacheline_aligned<Mutex> mutex_;
    std::array<std::vector<Slot>, K> heaps_{};
    std::array<std::atomic<size_t>, K> qsize_{};

    // key hashes of recently evicted objects (only if the policy uses it)
    facebook::cachelib::util::FIFOConcurrentHashSet32 ghost_;
    size_t ghostCap_{0};
  };
};

template <class Policy>
const int MMPQ<Policy>::kId = Policy::kMMTypeId;

} // namespace facebook::cachelib
