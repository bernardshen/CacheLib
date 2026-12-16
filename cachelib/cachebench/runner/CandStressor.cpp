#include "cachelib/allocator/pmopt/CandAllocator.h"
#include "cachelib/cachebench/runner/CandStressor.h"

#include "cachelib/cachebench/runner/AsyncCacheStressor.h"
#include "cachelib/cachebench/runner/CacheStressor.h"

namespace facebook::cachelib::cachebench {

template <>
inline PQCandAllocator::MMConfig
makeMMConfig<PQCandAllocator, PQCandAllocator::MMConfig>(const CacheConfig&) {
  return PQCandAllocator::MMConfig{};
}

std::unique_ptr<Stressor> makeCandStressor(
    const CacheConfig& cacheConfig,
    const StressorConfig& config,
    std::unique_ptr<GeneratorBase> generator) {
  if (config.name == "async") {
    return std::make_unique<AsyncCacheStressor<PQCandAllocator>>(
        cacheConfig, config, std::move(generator));
  }
  return std::make_unique<CacheStressor<PQCandAllocator>>(
      cacheConfig, config, std::move(generator));
}

} // namespace facebook::cachelib::cachebench
