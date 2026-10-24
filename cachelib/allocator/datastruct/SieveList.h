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

#include <folly/logging/xlog.h>

#include <memory>

#pragma GCC diagnostic push
#pragma GCC diagnostic ignored "-Wconversion"
#include "cachelib/allocator/serialize/gen-cpp2/objects_types.h"
#pragma GCC diagnostic pop

#include "cachelib/allocator/datastruct/DList.h"
#include "cachelib/common/CompilerUtils.h"

namespace facebook {
namespace cachelib {

// SIEVE ("SIEVE is Simpler than LRU", NSDI'24), following libCacheSim's Sieve.c:
// new items go to the head, a hit sets the visited bit, and eviction walks the
// hand towards the head clearing bits until it finds an unvisited item.
// Not thread safe, except markVisited(); the caller holds the MMSieve lock.
template <typename T, DListHook<T> T::* HookPtr>
class SieveList {
 public:
  using CompressedPtr = typename T::CompressedPtr;
  using PtrCompressor = typename T::PtrCompressor;
  using ADList = DList<T, HookPtr>;
  using RefFlags = typename T::Flags;
  using SieveListObject = serialization::SieveListObject;

  SieveList() = default;
  SieveList(const SieveList&) = delete;
  SieveList& operator=(const SieveList&) = delete;

  explicit SieveList(PtrCompressor compressor) noexcept {
    list_ = std::make_unique<ADList>(std::move(compressor));
  }

  // Restore SieveList from saved state. The hand is not saved; a null hand
  // starts the next eviction at the tail.
  //
  // @param object              Save SieveList object
  // @param compressor          PtrCompressor object
  SieveList(const SieveListObject& object, PtrCompressor compressor) {
    list_ = std::make_unique<ADList>(*object.fifo(), std::move(compressor));
  }

  /**
   * Exports the current state as a thrift object for later restoration.
   */
  SieveListObject saveState() const {
    SieveListObject state;
    *state.fifo() = list_->saveState();
    return state;
  }

  ADList& getList() const noexcept { return *list_; }

  size_t size() const noexcept { return list_->size(); }

  // The next item the eviction search looks at, or nullptr to start at the
  // tail.
  T* getHand() const noexcept { return hand_; }

  void add(T& node) noexcept {
    unmarkVisited(node);
    list_->linkAtHead(node);
  }

  // Unlinks the node, moving the hand off it first.
  void remove(T& node) noexcept {
    if (hand_ == &node) {
      hand_ = list_->getPrev(node);
    }
    list_->remove(node);
    unmarkVisited(node);
  }

  // The new node takes the old node's position and visited bit, and the hand
  // if it was on the old node.
  void replace(T& oldNode, T& newNode) noexcept {
    list_->replace(oldNode, newNode);
    setVisitedTo(newNode, isVisited(oldNode));
    unmarkVisited(oldNode);
    if (hand_ == &oldNode) {
      hand_ = &newNode;
    }
  }

  // First unvisited item from the hand, or nullptr if the list is empty or the
  // search ran out of steps (2 * size() per search).
  T* getEvictionCandidate(size_t& steps) noexcept {
    return search(hand_ != nullptr ? hand_ : list_->getTail(), steps);
  }

  // Continues the search past a candidate that could not be evicted, which is
  // left in place.
  T* getNextCandidate(T& curr, size_t& steps) noexcept {
    return search(prevOrTail(curr), steps);
  }

  // Records a hit; called without the container lock.
  static void markVisited(T& node) noexcept {
    if (!isVisited(node)) {
      node.template setFlag<kVisitedBit>();
    }
  }

  static bool isVisited(const T& node) noexcept {
    return node.template isFlagSet<kVisitedBit>();
  }

 private:
  static constexpr auto kVisitedBit = RefFlags::kMMFlag0;

  static void unmarkVisited(T& node) noexcept {
    node.template unSetFlag<kVisitedBit>();
  }

  static void setVisitedTo(T& node, bool value) noexcept {
    if (value) {
      node.template setFlag<kVisitedBit>();
    } else {
      node.template unSetFlag<kVisitedBit>();
    }
  }

  // The item before `node` (towards the head), wrapping from the head back to
  // the tail.
  T* prevOrTail(T& node) const noexcept {
    T* prev = list_->getPrev(node);
    return prev != nullptr ? prev : list_->getTail();
  }

  // Walks towards the head from `node`, clearing visited bits, to the first
  // unvisited item. 2 * size() steps reach every item even if all are pinned.
  T* search(T* node, size_t& steps) noexcept {
    const size_t maxSteps = 2 * list_->size();
    while (node != nullptr && steps < maxSteps) {
      ++steps;
      if (!isVisited(*node)) {
        hand_ = node;
        return node;
      }
      unmarkVisited(*node);
      node = prevOrTail(*node);
    }
    // out of steps: the next search continues from here
    if (node != nullptr) {
      hand_ = node;
    }
    return nullptr;
  }

  std::unique_ptr<ADList> list_;

  // next item the search looks at; nullptr means the tail
  T* hand_{nullptr};
};
} // namespace cachelib
} // namespace facebook
