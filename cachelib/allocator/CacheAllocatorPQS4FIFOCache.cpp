// [PMOptimizer] explicit instantiation of the PQS4FIFO (MMPQ) allocator
#include "cachelib/allocator/CacheAllocator.h"

namespace facebook::cachelib {
template class CacheAllocator<PQS4FIFOCacheTrait>;
}
