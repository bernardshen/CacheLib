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

#include <atomic>
#include <cstring>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wconversion"
#include <folly/Format.h>
#pragma GCC diagnostic pop
#include <folly/container/Array.h>
#include <folly/lang/Aligned.h>
#include <folly/synchronization/DistributedMutex.h>

#include <chrono>

#include "cachelib/allocator/Cache.h"
#include "cachelib/allocator/CacheStats.h"
#include "cachelib/allocator/Util.h"

#include "cachelib/allocator/datastruct/DList.h"
#include "cachelib/allocator/datastruct/S3FIFOList.h"
#include "cachelib/allocator/memory/serialize/gen-cpp2/objects_types.h"
#include "cachelib/common/CompilerUtils.h"
#include "cachelib/common/Mutex.h"

namespace facebook {
namespace cachelib {

// S3-FIFO eviction policy. The algorithm lives in S3FIFOList; this class adds
// the locking and the MMContainer interface CacheAllocator expects.
class MMS3FIFO {
 public:
  // unique identifier per MMType
  static const int kId;

  // forward declaration;
  template <typename T>
  using Hook = DListHook<T>;
  using SerializationType = serialization::MMS3FIFOObject;
  using SerializationConfigType = serialization::MMS3FIFOConfig;
  using SerializationTypeContainer = serialization::MMS3FIFOCollection;

  // Which FIFO an item is in: Prob is the small FIFO.
  enum LruType { Prob, Main, NumTypes };

  // Config class for MMS3FIFO
  struct Config {
    // create from serialized config
    explicit Config(SerializationConfigType configState)
        : Config(*configState.updateOnWrite(), *configState.updateOnRead()) {}

    // @param udpateOnW   whether to count writes as hits
    // @param updateOnR   whether to count reads as hits
    Config(bool updateOnW, bool updateOnR) : Config(0, updateOnW, updateOnR) {}

    // @param time        unused, kept for the common MMConfig signature
    // @param udpateOnW   whether to count writes as hits
    // @param updateOnR   whether to count reads as hits
    Config(uint32_t time, bool updateOnW, bool updateOnR)
        : updateOnWrite(updateOnW),
          updateOnRead(updateOnR),
          mmReconfigureIntervalSecs(std::chrono::seconds(time)) {}

    Config() = default;
    Config(const Config& rhs) = default;
    Config(Config&& rhs) = default;

    Config& operator=(const Config& rhs) = default;
    Config& operator=(Config&& rhs) = default;

    // tail hits tracking is not supported
    template <typename... Args>
    void addExtraConfig(Args&&...) {}

    // whether a write to an item counts as a hit for S3-FIFO.
    bool updateOnWrite{false};

    // whether a read of an item counts as a hit for S3-FIFO.
    bool updateOnRead{true};

    // Minimum interval between reconfigurations. If 0, reconfigure is never
    // called.
    std::chrono::seconds mmReconfigureIntervalSecs{};

    // Whether to use combined locking for withEvictionIterator.
    bool useCombinedLockForIterators{false};
  };

  // Thread-safe wrapper around the S3FIFO list.
  template <typename T, Hook<T> T::* HookPtr>
  struct Container {
   private:
    using FIFOList = S3FIFOList<T, HookPtr>;
    using ADList = typename FIFOList::ADList;
    using Mutex = folly::DistributedMutex;
    using LockHolder = std::unique_lock<Mutex>;
    using PtrCompressor = typename T::PtrCompressor;
    using Time = typename Hook<T>::Time;
    using CompressedPtr = typename T::CompressedPtr;

   public:
    Container() = default;
    Container(Config c, PtrCompressor compressor)
        : qdlist_(std::move(compressor)), config_(std::move(c)) {
      nextReconfigureTime_ =
          config_.mmReconfigureIntervalSecs.count() == 0
              ? std::numeric_limits<Time>::max()
              : static_cast<Time>(util::getCurrentTimeSec()) +
                    config_.mmReconfigureIntervalSecs.count();
    }
    Container(serialization::MMS3FIFOObject object, PtrCompressor compressor);

    Container(const Container&) = delete;
    Container& operator=(const Container&) = delete;

    // Eviction candidates in S3-FIFO order. Holds the container lock.
    class LockedIterator {
     public:
      // noncopyable but movable.
      LockedIterator(const LockedIterator&) = delete;
      LockedIterator& operator=(const LockedIterator&) = delete;

      LockedIterator(LockedIterator&&) noexcept = default;

      // Skips the current candidate, which is left in place.
      LockedIterator& operator++() noexcept {
        if (candidate_ != nullptr) {
          candidate_ = qdlist_->getNextCandidate(*candidate_, switched_);
        }
        return *this;
      }

      LockedIterator& operator--() {
        throw std::logic_error("Not implemented");
      }

      T* operator->() const noexcept { return candidate_; }
      T& operator*() const noexcept { return *candidate_; }

      explicit operator bool() const noexcept { return candidate_ != nullptr; }

      T* get() const noexcept { return candidate_; }

      // Invalidates the iterator and releases the lock.
      void reset() noexcept {
        candidate_ = nullptr;
        if (l_.owns_lock()) {
          l_.unlock();
        }
      }

      // Restarts the eviction search.
      void resetToBegin() noexcept {
        switched_ = false;
        candidate_ = qdlist_->getEvictionCandidate();
      }

     private:
      // private because it's easy to misuse and cause deadlock for MMS3FIFO
      LockedIterator& operator=(LockedIterator&&) noexcept = default;

      // create an iterator with the lock being held.
      LockedIterator(FIFOList* qdlist, LockHolder l) noexcept
          : qdlist_(qdlist), l_(std::move(l)) {
        candidate_ = qdlist_->getEvictionCandidate();
      }

      FIFOList* qdlist_{nullptr};
      T* candidate_{nullptr};
      // Whether the search has moved on to the other FIFO.
      bool switched_{false};
      LockHolder l_;

      // only the container can create iterators
      friend Container<T, HookPtr>;
    };

    // Records a hit on the node for S3-FIFO. Does not take the lock.
    //
    // @param node  node that we want to mark as relevant/accessed
    // @param mode  the mode for the access operation.
    //
    // @return      True if the node's hit counter was incremented.
    bool recordAccess(T& node, AccessMode mode) noexcept;

    // adds the given node into the container and marks it as being present in
    // the container. The node goes to the head of main if its key is in the
    // ghost, else to the head of small.
    //
    // @param node  The node to be added to the container.
    // @return  True if the node was successfully added to the container. False
    //          if the node was already in the contianer. On error state of node
    //          is unchanged.
    bool add(T& node) noexcept;

    // removes the node from the container without recording it in the ghost.
    //
    // @param node  The node to be removed from the container.
    // @return  True if the node was successfully removed from the container.
    //          False if the node was not part of the container. On error, the
    //          state of node is unchanged.
    bool remove(T& node) noexcept;

    // Evicts the iterator's current node and leaves the iterator empty. Keys
    // evicted from small go to the ghost.
    //
    // @param it    Iterator that will be removed
    void remove(LockedIterator& it) noexcept;

    // replaces one node with another, at the same position
    //
    // @param oldNode   node being replaced
    // @param newNode   node to replace oldNode with
    //
    // @return true  If the replace was successful. Returns false if the
    //               destination node did not exist in the container, or if the
    //               source node already existed.
    bool replace(T& oldNode, T& newNode) noexcept;

    // Obtain an iterator over eviction candidates. This iterator holds a lock
    // to this container and only one such iterator can exist at a time
    LockedIterator getEvictionIterator() noexcept;

    template <typename F>
    void withEvictionIterator(F&& fun) {
      fun(getEvictionIterator());
    }

    template <typename F>
    void withContainerLock(F&& fun) {
      LockHolder l(*lruMutex_);
      fun();
    }

    // get copy of current config
    Config getConfig() const;

    // override the existing config with the new one.
    void setConfig(const Config& newConfig);

    bool isEmpty() const noexcept { return size() == 0; }

    // reconfigure the MMContainer. No-op for S3FIFO apart from scheduling.
    void reconfigureLocked(const Time& currTime);

    // returns the number of elements in the container
    size_t size() const noexcept {
      return lruMutex_->lock_combine([this]() { return qdlist_.size(); });
    }

    // Eviction age stats: warmQueueStat is main, coldQueueStat is small.
    EvictionAgeStat getEvictionAgeStat(uint64_t projectedLength) const noexcept;

    // for saving the state of the container
    //
    // precondition:  serialization must happen without any reader or writer
    // present. Any modification of this object afterwards will result in an
    // invalid, inconsistent state for the serialized data.
    //
    serialization::MMS3FIFOObject saveState() const noexcept;

    // return the stats for this container.
    MMContainerStat getStats() const noexcept;

    LruType getLruType(const T& node) const noexcept {
      return FIFOList::isMain(node) ? LruType::Main : LruType::Prob;
    }

   private:
    EvictionAgeStat getEvictionAgeStatLocked(
        uint64_t projectedLength) const noexcept;

    static void fillQueueStat(const ADList& list,
                              Time currTime,
                              uint64_t projectedLength,
                              EvictionStatPerType& stat) noexcept;

    static Time getUpdateTime(const T& node) noexcept {
      return (node.*HookPtr).getUpdateTime();
    }

    static void setUpdateTime(T& node, Time time) noexcept {
      (node.*HookPtr).setUpdateTime(time);
    }

    // protects all operations on the lists. We never really just read the
    // state of the lists. Hence we dont really require a RW mutex at this
    // point of time.
    mutable folly::cacheline_aligned<Mutex> lruMutex_;

    // small FIFO, main FIFO and ghost
    FIFOList qdlist_{};

    // Config for this container.
    // Write access to the MMS3FIFO Config is serialized.
    // Reads may be racy.
    Config config_{};

    // The next time to reconfigure the container.
    std::atomic<Time> nextReconfigureTime_{};

    FRIEND_TEST(MMS3FIFOTest, Reconfigure);
  };
};
} // namespace cachelib
} // namespace facebook

#include "cachelib/allocator/MMS3FIFO-inl.h"
