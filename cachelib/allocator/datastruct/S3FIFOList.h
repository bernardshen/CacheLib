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

#include <folly/Range.h>
#include <folly/hash/Hash.h>
#include <folly/logging/xlog.h>

#include <algorithm>
#include <cstdlib>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wconversion"
#include "cachelib/allocator/serialize/gen-cpp2/objects_types.h"
#pragma GCC diagnostic pop

#include "cachelib/allocator/datastruct/AtomicFIFOHashTable.h"
#include "cachelib/allocator/datastruct/DList.h"
#include "cachelib/common/CompilerUtils.h"

namespace facebook {
namespace cachelib {

// S3-FIFO ("FIFO queues are all you need for cache eviction", SOSP'23), following
// libCacheSim's S3FIFOv0: a small FIFO (10%), a main FIFO (clock with a 2-bit
// counter) and a ghost of keys evicted from small. Sizes are in items, since a
// list holds one allocation class. Not thread safe, except incFreq(); the caller
// holds the MMS3FIFO lock.
template <typename T, DListHook<T> T::* HookPtr>
class S3FIFOList {
 public:
  using CompressedPtr = typename T::CompressedPtr;
  using PtrCompressor = typename T::PtrCompressor;
  using ADList = DList<T, HookPtr>;
  using RefFlags = typename T::Flags;
  using S3FIFOListObject = serialization::S3FIFOListObject;

  static constexpr double kSmallRatio = 0.10;
  static constexpr double kGhostRatio = 0.90;
  // hits needed in small to move to main (libCacheSim's default is 2)
  static constexpr uint8_t kMoveToMainThreshold = 1;
  static constexpr uint8_t kMaxFreq = 3;

  S3FIFOList() = default;
  S3FIFOList(const S3FIFOList&) = delete;
  S3FIFOList& operator=(const S3FIFOList&) = delete;

  explicit S3FIFOList(PtrCompressor compressor) noexcept {
    pfifo_ = std::make_unique<ADList>(compressor);
    mfifo_ = std::make_unique<ADList>(compressor);
  }

  // Restore S3FIFOList from saved state. The ghost is not saved.
  //
  // @param object              Save S3FIFOList object
  // @param compressor          PtrCompressor object
  S3FIFOList(const S3FIFOListObject& object, PtrCompressor compressor) {
    pfifo_ = std::make_unique<ADList>(*object.pfifo(), compressor);
    mfifo_ = std::make_unique<ADList>(*object.mfifo(), compressor);
  }

  /**
   * Exports the current state as a thrift object for later restoration.
   */
  S3FIFOListObject saveState() const {
    S3FIFOListObject state;
    *state.pfifo() = pfifo_->saveState();
    *state.mfifo() = mfifo_->saveState();
    return state;
  }

  ADList& getListSmall() const noexcept { return *pfifo_; }

  ADList& getListMain() const noexcept { return *mfifo_; }

  size_t size() const noexcept { return pfifo_->size() + mfifo_->size(); }

  void add(T& node) noexcept {
    setFreq(node, 0);
    if (ghost_.initialized() && ghost_.contains(hashNode(node))) {
      markMain(node);
      mfifo_->linkAtHead(node);
    } else {
      unmarkMain(node);
      pfifo_->linkAtHead(node);
    }
  }

  // Unlinks the node without recording it in the ghost. Used for deletes,
  // overwrites and slab release.
  void remove(T& node) noexcept {
    listOf(node).remove(node);
    unmarkMain(node);
    setFreq(node, 0);
  }

  // Unlinks a node chosen by the eviction search. Keys evicted from small go
  // to the ghost.
  void evict(T& node) noexcept {
    if (!isMain(node)) {
      resizeGhostIfNeeded();
      ghost_.insert(hashNode(node));
    }
    remove(node);
  }

  void replace(T& oldNode, T& newNode) noexcept {
    listOf(oldNode).replace(oldNode, newNode);
    if (isMain(oldNode)) {
      markMain(newNode);
    } else {
      unmarkMain(newNode);
    }
    setFreq(newNode, getFreq(oldNode));
    unmarkMain(oldNode);
    setFreq(oldNode, 0);
  }

  // Item to evict; moves and reinserts the items the scan passes over.
  T* getEvictionCandidate() noexcept {
    if (evictFromSmall()) {
      if (T* node = scanSmall(pfifo_->getTail())) {
        return node;
      }
      // Every item in small had enough hits and moved to main.
    }
    return scanMain(mfifo_->getTail());
  }

  // Continues past a candidate that could not be evicted, switching to the
  // other queue at most once.
  T* getNextCandidate(T& curr, bool& switched) noexcept {
    const bool inMain = isMain(curr);
    T* next = inMain ? scanMain(mfifo_->getPrev(curr))
                     : scanSmall(pfifo_->getPrev(curr));
    if (next == nullptr && !switched) {
      switched = true;
      next = inMain ? scanSmall(pfifo_->getTail())
                    : scanMain(mfifo_->getTail());
    }
    return next;
  }

  // Records a hit; called without the container lock. Returns false if the
  // counter is already at kMaxFreq.
  static bool incFreq(T& node) noexcept {
    if (!node.template isFlagSet<kFreqBit0>()) {
      node.template setFlag<kFreqBit0>();
      return true;
    }
    if (!node.template isFlagSet<kFreqBit1>()) {
      node.template setFlag<kFreqBit1>();
      return true;
    }
    if (!node.template isFlagSet<kFreqBit2>()) {
      node.template setFlag<kFreqBit2>();
      return true;
    }
    return false;
  }

  static bool isMain(const T& node) noexcept {
    return node.template isFlagSet<kMainBit>();
  }

 private:
  // kMMFlag2 marks items in main. The counter is stored in unary in the other
  // three MM flags so that incFreq() can bump it with a single atomic set.
  static constexpr auto kMainBit = RefFlags::kMMFlag2;
  static constexpr auto kFreqBit0 = RefFlags::kMMFlag0;
  static constexpr auto kFreqBit1 = RefFlags::kMMFlag1;
  static constexpr auto kFreqBit2 = RefFlags::kMMFlag3;

  static void markMain(T& node) noexcept {
    node.template setFlag<kMainBit>();
  }

  static void unmarkMain(T& node) noexcept {
    node.template unSetFlag<kMainBit>();
  }

  static uint8_t getFreq(const T& node) noexcept {
    return static_cast<uint8_t>(node.template isFlagSet<kFreqBit0>()) +
           static_cast<uint8_t>(node.template isFlagSet<kFreqBit1>()) +
           static_cast<uint8_t>(node.template isFlagSet<kFreqBit2>());
  }

  static void setFreq(T& node, uint8_t freq) noexcept {
    setFlagTo<kFreqBit0>(node, freq >= 1);
    setFlagTo<kFreqBit1>(node, freq >= 2);
    setFlagTo<kFreqBit2>(node, freq >= 3);
  }

  template <RefFlags flag>
  static void setFlagTo(T& node, bool value) noexcept {
    if (value) {
      node.template setFlag<flag>();
    } else {
      node.template unSetFlag<flag>();
    }
  }

  ADList& listOf(const T& node) const noexcept {
    return isMain(node) ? *mfifo_ : *pfifo_;
  }

  // Evict from main if small is under its share, as in S3FIFOv0_evict.
  bool evictFromSmall() const noexcept {
    return pfifo_->size() > 0 &&
           static_cast<double>(pfifo_->size()) >=
               kSmallRatio * static_cast<double>(size());
  }

  // Walks small from `node` towards the head, moving items with enough hits
  // to main, and returns the first item to evict.
  T* scanSmall(T* node) noexcept {
    while (node != nullptr) {
      T* prev = pfifo_->getPrev(*node);
      if (getFreq(*node) < kMoveToMainThreshold) {
        return node;
      }
      pfifo_->remove(*node);
      setFreq(*node, 0);
      markMain(*node);
      mfifo_->linkAtHead(*node);
      node = prev;
    }
    return nullptr;
  }

  // Walks main towards the head, reinserting hit items at the head with the
  // counter decremented, and returns the first item with no hits.
  T* scanMain(T* node) noexcept {
    while (node != nullptr) {
      T* prev = mfifo_->getPrev(*node);
      const uint8_t freq = getFreq(*node);
      if (freq == 0) {
        return node;
      }
      setFreq(*node, static_cast<uint8_t>(std::min(freq, kMaxFreq) - 1));
      mfifo_->moveToHead(*node);
      // The head has nothing before it; look at it again.
      node = prev != nullptr ? prev : node;
    }
    return nullptr;
  }

  // Keeps the ghost at kGhostRatio of the class; rebuilt only when the class
  // size has changed by more than 1/8.
  void resizeGhostIfNeeded() noexcept {
    const auto target = static_cast<uint32_t>(
        std::max(1.0, kGhostRatio * static_cast<double>(size())));
    if (!ghost_.initialized()) {
      ghost_.setFIFOSize(target);
      ghost_.initHashtable();
      return;
    }
    const int64_t curr = ghost_.getFIFOSize();
    // The table rounds its size up to the next multiple of 8, hence the + 8.
    if (std::abs(static_cast<int64_t>(target) - curr) > curr / 8 + 8) {
      ghost_.resizeFIFO(target);
    }
  }

  static uint32_t hashNode(const T& node) noexcept {
    return static_cast<uint32_t>(
        folly::hasher<folly::StringPiece>()(node.getKey()));
  }

  std::unique_ptr<ADList> pfifo_;

  std::unique_ptr<ADList> mfifo_;

  AtomicFIFOHashTable ghost_;
};
} // namespace cachelib
} // namespace facebook
