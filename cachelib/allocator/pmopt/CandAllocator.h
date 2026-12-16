#pragma once

#include "cachelib/allocator/CacheAllocator.h"

// Load dependencies outside the rename scope. CacheTraits already brought
// in the baseline MMPQ and its policies. Never include this in shared headers.
#include "cachelib/allocator/Cache.h"
#include "cachelib/allocator/CacheStats.h"
#include "cachelib/allocator/Util.h"
#include "cachelib/allocator/memory/serialize/gen-cpp2/objects_types.h"
#include "cachelib/common/CompilerUtils.h"
#include "cachelib/common/FIFOConcurrentHashSet.h"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <bitset>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <deque>
#include <folly/Range.h>
#include <folly/hash/Hash.h>
#include <folly/lang/Aligned.h>
#include <folly/synchronization/DistributedMutex.h>
#include <functional>
#include <initializer_list>
#include <limits>
#include <list>
#include <map>
#include <memory>
#include <mutex>
#include <numeric>
#include <optional>
#include <queue>
#include <random>
#include <set>
#include <shared_mutex>
#include <span>
#include <stdexcept>
#include <tuple>
#include <type_traits>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>
#if defined(__x86_64__)
#include <x86intrin.h>
#endif

#define MMPQ MMPQCand
#define pmopt pmopt_cand
#include "cachelib/allocator/pmopt/cand/Container.h"
#undef pmopt
#undef MMPQ

namespace facebook::cachelib {

struct PQCandCacheTrait {
  using MMType = EvictionContainer;
  using AccessType = ChainedHashTable;
  using AccessTypeLocks = SharedMutexBuckets;
  using CompressedPtrType = CompressedPtr4B;
};

extern template class CacheAllocator<PQCandCacheTrait>;
using PQCandAllocator = CacheAllocator<PQCandCacheTrait>;

} // namespace facebook::cachelib
