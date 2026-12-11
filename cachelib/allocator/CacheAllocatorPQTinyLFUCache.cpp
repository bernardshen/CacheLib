// [PMOptimizer] explicit instantiation of the PQTinyLFU (MMPQ) allocator
#include "cachelib/allocator/CacheAllocator.h"

namespace facebook::cachelib {
template class CacheAllocator<PQTinyLFUCacheTrait>;
}
