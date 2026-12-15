// [PMOptimizer] explicit instantiation of the PQAdaptive (MMPQ) allocator
#include "cachelib/allocator/CacheAllocator.h"

namespace facebook::cachelib {
template class CacheAllocator<PQAdaptiveCacheTrait>;
}
