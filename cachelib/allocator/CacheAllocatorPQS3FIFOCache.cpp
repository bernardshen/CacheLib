// [PMOptimizer] explicit instantiation of the PQS3FIFO (MMPQ) allocator
#include "cachelib/allocator/CacheAllocator.h"

namespace facebook::cachelib {
template class CacheAllocator<PQS3FIFOCacheTrait>;
}
