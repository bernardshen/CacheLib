/*
 * [PMOptimizer] MMPQ: an eviction container with the policy separated from
 * the mechanism.
 *
 * Mechanism (this file): K binary heaps, each ordered by a per-object
 * priority; one lock per container; a ghost set that remembers key hashes of
 * evicted objects (optionally with a tag). An object can be in up to M of the
 * K heaps at the same time. It implements CacheLib's MMContainer interface.
 *
 * Policy (template parameter, see policy/*.h): decides which queues an object
 * is in and with what priority when it is inserted or accessed, which queue
 * to evict from, and whether the minimum object of that queue is evicted or
 * kept with new priorities. The policy never touches the data structures.
 *
 * What a policy declares (see PQPolicy.h for the types):
 *   Config, kMMTypeId, kNumQueues (K), kUsesGhost          required
 *   kMaxMemberships (M, default 1)   queues one object can be in at once
 *   ObjState (default none)          per-object state, any trivially copyable
 *                                    type; stored in the item header
 *   kGhostTagged (default false)     ghost entries carry a 64-bit tag
 *
 * Per-object metadata lives in Hook (in the item header, so it is part of
 * the cache memory): 4 bytes per membership, 4 bytes of update time, and the
 * policy's ObjState, at least 12 bytes in total (the size of the native DList
 * hook). The heap arrays and the ghost set are allocated on the heap, like
 * the native containers' ghost sets and frequency sketches.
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
#include <cstring>
#include <limits>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <type_traits>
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

  // the item header is not the fixed 32 bytes of the native containers
  static constexpr bool kVariableHookSize = true;

  // how many queues one object can be in at the same time
  static constexpr int kM = pmopt::detail::maxMemberships<Policy>();
  using ObjState = typename pmopt::detail::ObjStateOf<Policy>::type;
  static constexpr size_t kStateBytes =
      pmopt::detail::ObjStateOf<Policy>::bytes;
  static_assert(std::is_trivially_copyable_v<ObjState>,
                "Policy::ObjState must be trivially copyable");

  // Per-object metadata. One 4-byte slot per membership (queue id and index
  // in that queue's heap), the update time, and the policy's ObjState. Padded
  // to at least 12 bytes, the size of the native DList hook, so that a policy
  // with one queue and up to 4 bytes of state gives items of the same size as
  // the native containers. The priorities are kept in the heap slots.
  template <typename T>
  struct CACHELIB_PACKED_ATTR Hook {
    using Time = uint32_t;
    using CompressedPtrType = typename T::CompressedPtrType;
    using PtrCompressor = typename T::PtrCompressor;

    static constexpr uint32_t kIdxBits = 28;
    static constexpr uint32_t kIdxMask = (1u << kIdxBits) - 1;
    static constexpr uint32_t kEmpty = std::numeric_limits<uint32_t>::max();

    static constexpr size_t kFixedBytes = 4 * kM + 4;
    static constexpr size_t kMinBytes = 12;
    // bytes after the fixed part: the state, or padding up to kMinBytes
    static constexpr size_t kTailBytes =
        kFixedBytes + kStateBytes >= kMinBytes ? kStateBytes
                                               : kMinBytes - kFixedBytes;

    Time getUpdateTime() const noexcept { return updateTime_; }
    void setUpdateTime(Time t) noexcept { updateTime_ = t; }

    bool usedAt(int j) const noexcept { return slot_[j] != kEmpty; }
    uint8_t qidAt(int j) const noexcept {
      return static_cast<uint8_t>(slot_[j] >> kIdxBits);
    }
    uint32_t idxAt(int j) const noexcept { return slot_[j] & kIdxMask; }
    void setAt(int j, uint8_t q, uint32_t i) noexcept {
      slot_[j] = (static_cast<uint32_t>(q) << kIdxBits) | (i & kIdxMask);
    }
    void clearAt(int j) noexcept { slot_[j] = kEmpty; }
    void clearAll() noexcept {
      for (int j = 0; j < kM; ++j) {
        slot_[j] = kEmpty;
      }
    }
    // slot that holds the membership in queue q, or -1
    int find(uint8_t q) const noexcept {
      for (int j = 0; j < kM; ++j) {
        if (slot_[j] != kEmpty && qidAt(j) == q) {
          return j;
        }
      }
      return -1;
    }
    int freeSlot() const noexcept {
      for (int j = 0; j < kM; ++j) {
        if (slot_[j] == kEmpty) {
          return j;
        }
      }
      return -1;
    }
    // first queue the object is in (the only one when kM == 1)
    uint8_t firstQid() const noexcept {
      if constexpr (kM == 1) {
        return qidAt(0);
      } else {
        for (int j = 0; j < kM; ++j) {
          if (slot_[j] != kEmpty) {
            return qidAt(j);
          }
        }
        return qidAt(0);
      }
    }
    // the object moved to index i inside queue q's heap
    void setIdxIn(uint8_t q, uint32_t i) noexcept {
      if constexpr (kM == 1) {
        setAt(0, q, i);
      } else {
        setAt(find(q), q, i);
      }
    }

    uint32_t slot_[kM];  // per membership: queue id (4 bits), heap index (28)
    Time updateTime_{0}; // seconds; CacheItem::getLastAccessTime reads it
    [[no_unique_address]] pmopt::detail::Bytes<kTailBytes> state_; // ObjState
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
    static constexpr int M = kM;
    static_assert(K >= 1 && K <= 16, "MMPQ supports 1 to 16 queues");
    static_assert(M >= 1 && M <= K, "kMaxMemberships must be in 1..kNumQueues");
    static_assert(sizeof(Hook<T>) ==
                      Hook<T>::kFixedBytes + Hook<T>::kTailBytes,
                  "unexpected padding in MMPQ::Hook");

    static constexpr bool kGhostTagged = pmopt::detail::ghostTagged<Policy>();
    using Ghost = std::conditional_t<kGhostTagged,
                                     util::FIFOConcurrentHashSetPair32,
                                     util::FIFOConcurrentHashSet32>;

    // all memberships of one object
    using Prios = pmopt::PrioSet<M>;

    // One heap entry. The priority is kept here so that heap comparisons do
    // not touch the items.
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

      // The queue the object is in. With kMaxMemberships > 1: the first one.
      uint8_t qid() const noexcept { return hook().firstQid(); }
      bool inQueue(uint8_t q) const noexcept { return hook().find(q) >= 0; }
      // All memberships with their priorities; only under the container lock
      // (onInsert, onAccessLocked, afterInsert, chooseQueue, onEvict).
      Prios prios() const noexcept { return c_.membershipLocked(n_); }
      pmopt::Prio prio() const noexcept { return prios().p[0]; }

      // The policy's per-object state (Policy::ObjState), zeroed on insert.
      // Write it only under the container lock.
      ObjState state() const noexcept {
        ObjState s{};
        if constexpr (kStateBytes > 0) {
          std::memcpy(&s, hook().state_.data(), kStateBytes);
        }
        return s;
      }
      void setState(const ObjState& s) noexcept {
        if constexpr (kStateBytes > 0) {
          std::memcpy(hook().state_.data(), &s, kStateBytes);
        }
      }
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
      // number of objects in queue q
      size_t size(uint8_t q) const noexcept { return c_.heaps_[q].size(); }
      // number of objects in the container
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
      // Set the queues an object is in and its priorities (a Prio or a
      // PrioSet): it leaves the queues that are not named.
      template <class PS>
      void move(Obj& o, const PS& ps) noexcept {
        c_.setMembershipLocked(o.node(), ps);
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
    // skipped candidates are taken out of their heaps and put back when the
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
            curGhostTag_(o.curGhostTag_),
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
          aside_.push_back({cur_, c_->membershipLocked(*cur_)});
          c_->eraseLocked(*cur_);
          cur_ = c_->nextCandidateLocked(curToGhost_, curGhostTag_);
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
        cur_ = c_->nextCandidateLocked(curToGhost_, curGhostTag_);
      }

     private:
      LockedIterator(LockHolder l, Container& c) noexcept
          : l_(std::move(l)), c_(&c) {
        cur_ = c_->nextCandidateLocked(curToGhost_, curGhostTag_);
      }

      friend Container<T, HookPtr>;

      LockHolder l_;
      Container* c_;
      T* cur_{nullptr};
      bool curToGhost_{false};
      uint64_t curGhostTag_{0};
      std::vector<std::pair<T*, Prios>> aside_;
    };

    // Records an access. The policy decides, without the lock, whether the
    // priority changes; only then is the lock taken.
    //
    // A hit changes the rank inside a queue, never the queues the object is
    // in: onAccess ran without the lock, and the object may have been moved
    // since (by an insert or an eviction on another thread). With one
    // membership the `qid` of the policy's answer is ignored and the current
    // queue is used; with several, entries for queues the object is not in
    // are ignored.
    bool recordAccess(T& node, AccessMode mode) noexcept {
      if ((mode == AccessMode::kWrite && !config_.updateOnWrite) ||
          (mode == AccessMode::kRead && !config_.updateOnRead)) {
        return false;
      }
      if (!node.isInMMContainer()) {
        return false;
      }
      Obj o(node, *this);
      const auto p = policy_.onAccess(o);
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
      applyAccessLocked(node, *p);
      (node.*HookPtr).updateTime_ = now;
      return true;
    }

    // Adds a node. Returns false if it was already in the container.
    bool add(T& node) noexcept {
      const auto now = static_cast<Time>(util::getCurrentTimeSec());
      pmopt::GhostHit ghostHit;
      if constexpr (Policy::kUsesGhost) {
        ghostHit = ghostLookup(Obj(node, *this).hash32());
      }
      LockHolder l(*mutex_);
      if (node.isInMMContainer()) {
        return false;
      }
      auto& hk = hookOf(node);
      hk.clearAll();
      if constexpr (Hook<T>::kTailBytes > 0) {
        std::memset(hk.state_.data(), 0, Hook<T>::kTailBytes);
      }
      Obj o(node, *this);
      o.resetFreq();
      o.unmarkAccessed();
      pushAllLocked(node, policy_.onInsert(o, ghostHit));
      nobj_.store(nobj_.load(std::memory_order_relaxed) + 1,
                  std::memory_order_relaxed);
      node.markInMMContainer();
      hk.updateTime_ = now;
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
        forgetLocked(node);
      }
      if constexpr (Policy::kUsesGhost) {
        if (toGhost) {
          ghostInsert(h, 0);
        }
      }
      return true;
    }

    // Evicts the iterator's current candidate and advances to the next one.
    void remove(LockedIterator& it) noexcept {
      T& node = *it;
      XDCHECK(node.isInMMContainer());
      const bool toGhost = it.curToGhost_;
      const uint64_t tag = it.curGhostTag_;
      uint32_t h = 0;
      if constexpr (Policy::kUsesGhost) {
        if (toGhost) {
          h = Obj(node, *this).hash32();
        }
      }
      eraseLocked(node);
      forgetLocked(node);
      if constexpr (Policy::kUsesGhost) {
        if (toGhost) {
          ghostInsert(h, tag);
        }
      }
      it.cur_ = nextCandidateLocked(it.curToGhost_, it.curGhostTag_);
    }

    // Replaces oldNode by newNode at the same positions (slab release).
    bool replace(T& oldNode, T& newNode) noexcept {
      LockHolder l(*mutex_);
      if (!oldNode.isInMMContainer() || newNode.isInMMContainer()) {
        return false;
      }
      auto& oh = oldNode.*HookPtr;
      auto& nh = newNode.*HookPtr;
      std::memcpy(static_cast<void*>(&nh), &oh, sizeof(Hook<T>));
      for (int j = 0; j < M; ++j) {
        if (nh.usedAt(j)) {
          heaps_[nh.qidAt(j)][nh.idxAt(j)].ptr = compressor_.compress(&newNode);
        }
      }
      oh.clearAll();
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
      return nobj_.load(std::memory_order_relaxed);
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
      return (node.*HookPtr).firstQid() == 1 ? LruType::Tiny : LruType::Main;
    }

    const Policy& policy() const noexcept { return policy_; }

   private:
    // ---- everything below runs under the lock ----
    T* ptrOf(const Slot& s) const noexcept {
      return compressor_.unCompress(s.ptr);
    }
    static Hook<T>& hookOf(T& n) noexcept { return n.*HookPtr; }

    // number of objects in the container (an object in several queues counts
    // once; candidates an eviction iterator has set aside still count)
    size_t totalLocked() const noexcept {
      return nobj_.load(std::memory_order_relaxed);
    }

    void forgetLocked(T& n) noexcept {
      nobj_.store(nobj_.load(std::memory_order_relaxed) - 1,
                  std::memory_order_relaxed);
      n.unmarkInMMContainer();
    }

    T* topLocked(uint8_t q) const noexcept {
      return heaps_[q].empty() ? nullptr : ptrOf(heaps_[q][0]);
    }

    // ---- binary heap ----
    void siftUp(uint8_t q, uint32_t i) noexcept {
      auto& h = heaps_[q];
      const Slot s = h[i];
      while (i > 0) {
        const uint32_t p = (i - 1) / 2;
        if (!(s.prio < h[p].prio)) {
          break;
        }
        h[i] = h[p];
        hookOf(*ptrOf(h[i])).setIdxIn(q, i);
        i = p;
      }
      h[i] = s;
      hookOf(*ptrOf(s)).setIdxIn(q, i);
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
        hookOf(*ptrOf(h[i])).setIdxIn(q, i);
        i = c;
      }
      h[i] = s;
      hookOf(*ptrOf(s)).setIdxIn(q, i);
    }

    // ---- memberships ----
    // Add n to queue p.qid. A membership beyond kMaxMemberships is dropped.
    void pushLocked(T& n, pmopt::Prio p) noexcept {
      auto& hk = hookOf(n);
      int j = 0;
      if constexpr (M > 1) {
        j = hk.freeSlot();
        if (j < 0) {
          return;
        }
      }
      auto& h = heaps_[p.qid];
      hk.setAt(j, p.qid, static_cast<uint32_t>(h.size()));
      h.push_back(Slot{p.inq, compressor_.compress(&n)});
      qsize_[p.qid].fetch_add(1, std::memory_order_relaxed);
      siftUp(p.qid, static_cast<uint32_t>(h.size() - 1));
    }
    void pushAllLocked(T& n, pmopt::Prio p) noexcept { pushLocked(n, p); }
    template <int N>
    void pushAllLocked(T& n, const pmopt::PrioSet<N>& ps) noexcept {
      for (const auto& p : ps) {
        pushLocked(n, p);
      }
    }

    // Take n out of the queue recorded in its slot j.
    void eraseSlotLocked(T& n, int j) noexcept {
      auto& hk = hookOf(n);
      const uint8_t q = hk.qidAt(j);
      const uint32_t i = hk.idxAt(j);
      auto& h = heaps_[q];
      XDCHECK_LT(i, h.size());
      const Slot last = h.back();
      h.pop_back();
      qsize_[q].fetch_sub(1, std::memory_order_relaxed);
      hk.clearAt(j);
      if (i < h.size()) {
        h[i] = last;
        hookOf(*ptrOf(last)).setIdxIn(q, i);
        if (i > 0 && h[i].prio < h[(i - 1) / 2].prio) {
          siftUp(q, i);
        } else {
          siftDown(q, i);
        }
      }
    }

    // Take n out of all its queues.
    void eraseLocked(T& n) noexcept {
      auto& hk = hookOf(n);
      for (int j = 0; j < M; ++j) {
        if (hk.usedAt(j)) {
          eraseSlotLocked(n, j);
        }
      }
    }

    // New priority for the membership in slot j, same queue.
    void reprioSlotLocked(T& n, int j, double inq) noexcept {
      auto& hk = hookOf(n);
      const uint8_t q = hk.qidAt(j);
      const uint32_t i = hk.idxAt(j);
      const double old = heaps_[q][i].prio;
      heaps_[q][i].prio = inq;
      if (inq < old) {
        siftUp(q, i);
      } else {
        siftDown(q, i);
      }
    }

    // Make `ps` the memberships of n: leave the queues not named, change the
    // priority where it stays, join the new ones.
    template <int N>
    void setMembershipLocked(T& n, const pmopt::PrioSet<N>& ps) noexcept {
      auto& hk = hookOf(n);
      if constexpr (M == 1) {
        if (ps.n == 0) {
          return;
        }
        const pmopt::Prio p = ps.p[0];
        if (!hk.usedAt(0)) {
          pushLocked(n, p);
        } else if (p.qid != hk.qidAt(0)) {
          eraseSlotLocked(n, 0);
          pushLocked(n, p);
        } else {
          reprioSlotLocked(n, 0, p.inq);
        }
      } else {
        for (int j = 0; j < M; ++j) {
          if (!hk.usedAt(j)) {
            continue;
          }
          bool stays = false;
          for (const auto& p : ps) {
            stays = stays || p.qid == hk.qidAt(j);
          }
          if (!stays) {
            eraseSlotLocked(n, j);
          }
        }
        for (const auto& p : ps) {
          const int j = hk.find(p.qid);
          if (j >= 0) {
            reprioSlotLocked(n, j, p.inq);
          } else {
            pushLocked(n, p);
          }
        }
      }
    }
    void setMembershipLocked(T& n, pmopt::Prio p) noexcept {
      setMembershipLocked(n, pmopt::PrioSet<1>(p));
    }

    // A hit: new in-queue priorities, queues unchanged (see recordAccess).
    void applyAccessLocked(T& n, pmopt::Prio p) noexcept {
      auto& hk = hookOf(n);
      if constexpr (M == 1) {
        if (hk.usedAt(0)) {
          reprioSlotLocked(n, 0, p.inq);
        }
      } else {
        const int j = hk.find(p.qid);
        if (j >= 0) {
          reprioSlotLocked(n, j, p.inq);
        }
      }
    }
    template <int N>
    void applyAccessLocked(T& n, const pmopt::PrioSet<N>& ps) noexcept {
      for (const auto& p : ps) {
        applyAccessLocked(n, p);
        if constexpr (M == 1) {
          break;
        }
      }
    }

    Prios membershipLocked(T& n) const noexcept {
      Prios ps;
      const auto& hk = n.*HookPtr;
      for (int j = 0; j < M; ++j) {
        if (hk.usedAt(j)) {
          ps.add(pmopt::Prio{hk.qidAt(j),
                             heaps_[hk.qidAt(j)][hk.idxAt(j)].prio});
        }
      }
      return ps;
    }

    void restoreLocked(std::vector<std::pair<T*, Prios>>& aside) noexcept {
      for (auto& [n, ps] : aside) {
        pushAllLocked(*n, ps);
      }
    }

    // Asks the policy which queue to evict from and whether its minimum is
    // evicted or kept, until it names a victim. `toGhost` and `tag` are the
    // policy's choice for that victim.
    T* nextCandidateLocked(bool& toGhost, uint64_t& tag) noexcept {
      Queues qv(*this);
      // a policy that keeps everything must still terminate
      size_t budget = 2 * totalLocked() + K + 8;
      while (budget-- > 0) {
        if (totalLocked() == 0) {
          return nullptr;
        }
        uint8_t q = policy_.chooseQueue(qv);
        T* n = q < K ? topLocked(q) : nullptr;
        for (int i = 0; n == nullptr && i < K; ++i) {
          q = static_cast<uint8_t>(i);
          n = topLocked(q);
        }
        if (n == nullptr) {
          return nullptr; // everything left is set aside by this iterator
        }
        Obj o(*n, *this);
        const auto d = policy_.onEvict(o, q, qv);
        if (d.keep) {
          setMembershipLocked(*n, d.prios);
          continue;
        }
        toGhost = d.toGhost;
        tag = d.ghostTag;
        return n;
      }
      for (int i = 0; i < K; ++i) {
        if (T* n = topLocked(static_cast<uint8_t>(i))) {
          toGhost = false;
          tag = 0;
          return n;
        }
      }
      return nullptr;
    }

    // ---- ghost ----
    pmopt::GhostHit ghostLookup(uint32_t h) noexcept {
      pmopt::GhostHit g;
      if constexpr (kGhostTagged) {
        const auto r = ghost_.containsWithTS(h);
        g.hit = r.first;
        g.tag = r.second;
      } else {
        g.hit = ghost_.contains(h);
      }
      return g;
    }
    void ghostInsert(uint32_t h, uint64_t tag) noexcept {
      if constexpr (kGhostTagged) {
        ghost_.insert(h, tag);
      } else {
        (void)tag;
        ghost_.insert(h);
      }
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
    std::atomic<size_t> nobj_{0};

    // key hashes of recently evicted objects (only if the policy uses it)
    Ghost ghost_;
    size_t ghostCap_{0};
  };
};

template <class Policy>
const int MMPQ<Policy>::kId = Policy::kMMTypeId;

} // namespace facebook::cachelib
