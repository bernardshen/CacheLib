// [PMOptimizer] explicit instantiation of the PQLru (MMPQ) allocator
#include "cachelib/allocator/CacheAllocator.h"

namespace facebook::cachelib {
template class CacheAllocator<PQLruCacheTrait>;
}
