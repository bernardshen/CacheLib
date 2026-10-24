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

namespace facebook {
namespace cachelib {

/* Container Interface Implementation */
template <typename T, MMSieve::Hook<T> T::* HookPtr>
MMSieve::Container<T, HookPtr>::Container(serialization::MMSieveObject object,
                                          PtrCompressor compressor)
    : slist_(*object.slist(), compressor), config_(*object.config()) {
  nextReconfigureTime_ = config_.mmReconfigureIntervalSecs.count() == 0
                             ? std::numeric_limits<Time>::max()
                             : static_cast<Time>(util::getCurrentTimeSec()) +
                                   config_.mmReconfigureIntervalSecs.count();
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
bool MMSieve::Container<T, HookPtr>::recordAccess(T& node,
                                                  AccessMode mode) noexcept {
  if ((mode == AccessMode::kWrite && !config_.updateOnWrite) ||
      (mode == AccessMode::kRead && !config_.updateOnRead)) {
    return false;
  }
  if (!node.isInMMContainer()) {
    return false;
  }
  SList::markVisited(node);
  return true;
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
cachelib::EvictionAgeStat MMSieve::Container<T, HookPtr>::getEvictionAgeStat(
    uint64_t projectedLength) const noexcept {
  return lruMutex_->lock_combine([this, projectedLength]() {
    return getEvictionAgeStatLocked(projectedLength);
  });
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
cachelib::EvictionAgeStat
MMSieve::Container<T, HookPtr>::getEvictionAgeStatLocked(
    uint64_t projectedLength) const noexcept {
  EvictionAgeStat stat{};
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());
  const ADList& list = slist_.getList();
  EvictionStatPerType& warm = stat.warmQueueStat;

  // The eviction point: the hand, or the tail when the hand is null.
  const T* node =
      slist_.getHand() != nullptr ? slist_.getHand() : list.getTail();
  warm.size = list.size();
  warm.oldestElementAge = node ? currTime - getUpdateTime(*node) : 0;
  // eviction point after projectedLength more steps of the search
  const uint64_t steps = std::min<uint64_t>(projectedLength, list.size());
  for (uint64_t numSeen = 0; numSeen < steps && node != nullptr; numSeen++) {
    const T* prev = list.getPrev(*node);
    node = prev != nullptr ? prev : list.getTail();
  }
  warm.projectedAge =
      node ? currTime - getUpdateTime(*node) : warm.oldestElementAge;
  return stat;
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
void MMSieve::Container<T, HookPtr>::setConfig(const Config& newConfig) {
  lruMutex_->lock_combine([this, newConfig]() {
    config_ = newConfig;
    nextReconfigureTime_ = config_.mmReconfigureIntervalSecs.count() == 0
                               ? std::numeric_limits<Time>::max()
                               : static_cast<Time>(util::getCurrentTimeSec()) +
                                     config_.mmReconfigureIntervalSecs.count();
  });
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
typename MMSieve::Config MMSieve::Container<T, HookPtr>::getConfig() const {
  return lruMutex_->lock_combine([this]() { return config_; });
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
bool MMSieve::Container<T, HookPtr>::add(T& node) noexcept {
  const auto currTime = static_cast<Time>(util::getCurrentTimeSec());

  return lruMutex_->lock_combine([this, &node, currTime]() {
    if (node.isInMMContainer()) {
      return false;
    }
    slist_.add(node);
    node.markInMMContainer();
    setUpdateTime(node, currTime);
    return true;
  });
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
typename MMSieve::Container<T, HookPtr>::LockedIterator
MMSieve::Container<T, HookPtr>::getEvictionIterator() noexcept {
  LockHolder l(*lruMutex_);
  return LockedIterator{&slist_, std::move(l)};
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
void MMSieve::Container<T, HookPtr>::remove(LockedIterator& it) noexcept {
  // The iterator already holds the lock.
  XDCHECK(it);
  T& node = *it;
  XDCHECK(node.isInMMContainer());
  it.candidate_ = nullptr;
  slist_.remove(node);
  node.unmarkInMMContainer();
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
bool MMSieve::Container<T, HookPtr>::remove(T& node) noexcept {
  return lruMutex_->lock_combine([this, &node]() {
    if (!node.isInMMContainer()) {
      return false;
    }
    slist_.remove(node);
    node.unmarkInMMContainer();
    return true;
  });
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
bool MMSieve::Container<T, HookPtr>::replace(T& oldNode, T& newNode) noexcept {
  return lruMutex_->lock_combine([this, &oldNode, &newNode]() {
    if (!oldNode.isInMMContainer() || newNode.isInMMContainer()) {
      return false;
    }
    const auto updateTime = getUpdateTime(oldNode);
    slist_.replace(oldNode, newNode);
    oldNode.unmarkInMMContainer();
    newNode.markInMMContainer();
    setUpdateTime(newNode, updateTime);
    return true;
  });
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
serialization::MMSieveObject MMSieve::Container<T, HookPtr>::saveState()
    const noexcept {
  serialization::MMSieveConfig configObject;
  *configObject.updateOnWrite() = config_.updateOnWrite;
  *configObject.updateOnRead() = config_.updateOnRead;

  serialization::MMSieveObject object;
  *object.config() = configObject;
  *object.slist() = slist_.saveState();
  return object;
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
MMContainerStat MMSieve::Container<T, HookPtr>::getStats() const noexcept {
  auto stat = lruMutex_->lock_combine([this]() {
    // insertion time at the eviction point (hand or tail), 0 if empty
    const T* node = slist_.getHand() != nullptr ? slist_.getHand()
                                                : slist_.getList().getTail();
    const uint64_t oldestTime = node ? getUpdateTime(*node) : 0;
    // we return by array here because DistributedMutex is fastest when the
    // output data fits within 48 bytes.
    return folly::make_array<uint64_t>(slist_.size(), oldestTime);
  });
  return {stat[0] /* size */, stat[1] /* oldest time */, 0 /* refresh time */,
          0, 0, 0, 0, 0};
}

template <typename T, MMSieve::Hook<T> T::* HookPtr>
void MMSieve::Container<T, HookPtr>::reconfigureLocked(const Time& currTime) {
  if (currTime < nextReconfigureTime_) {
    return;
  }
  nextReconfigureTime_ = currTime + config_.mmReconfigureIntervalSecs.count();
}
} // namespace cachelib
} // namespace facebook
