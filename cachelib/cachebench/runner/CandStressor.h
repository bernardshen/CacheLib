#pragma once

#include "cachelib/cachebench/runner/Stressor.h"

namespace facebook::cachelib::cachebench {

std::unique_ptr<Stressor> makeCandStressor(
    const CacheConfig& cacheConfig,
    const StressorConfig& config,
    std::unique_ptr<GeneratorBase> generator);

} // namespace facebook::cachelib::cachebench
