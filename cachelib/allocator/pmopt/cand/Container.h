#pragma once

#include "cachelib/allocator/pmopt/cand/MMPQ.h"
#include "cachelib/allocator/pmopt/cand/Policy.h"

namespace facebook::cachelib {
using EvictionContainer = MMPQ<pmopt::EvictionPolicy>;
} // namespace facebook::cachelib
