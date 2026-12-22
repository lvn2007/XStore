#pragma once
#include <algorithm>
#include <atomic>
#include <cstddef>

#include <unistd.h>

#include "XStore/XStore_Tunables.h"

// Process-wide byte count of the block caches of every ZoneMapFile and CatIdxFile (see SIDECAR_CACHE_* in the tunables).
// A file adds its blocks' bytes when it caches them and subtracts them when it drops them; whoever is over the budget
// evicts down to the floor. Relaxed atomics: it is a soft limit, a stale read costs a block too many or too few for a moment.
namespace xstore {

// The budget: SIDECAR_CACHE_BUDGET_BYTES, or the host's memory / SIDECAR_CACHE_BUDGET_RAM_DIVISOR if that is less.
[[nodiscard]] inline size_t SidecarCacheDefaultBudget() noexcept {
    const long pages = sysconf(_SC_PHYS_PAGES);
    const long page_size = sysconf(_SC_PAGE_SIZE);
    if (pages <= 0 || page_size <= 0) return XStoreTunables::SIDECAR_CACHE_BUDGET_BYTES;
    const size_t ram = static_cast<size_t>(pages) * static_cast<size_t>(page_size);
    return std::min(XStoreTunables::SIDECAR_CACHE_BUDGET_BYTES, ram / XStoreTunables::SIDECAR_CACHE_BUDGET_RAM_DIVISOR);
}

inline std::atomic<size_t> g_sidecar_cache_bytes{0};
inline std::atomic<size_t> g_sidecar_cache_budget{SidecarCacheDefaultBudget()};

inline void SidecarCacheAdd(size_t bytes) noexcept { g_sidecar_cache_bytes.fetch_add(bytes, std::memory_order_relaxed); }
inline void SidecarCacheSub(size_t bytes) noexcept { g_sidecar_cache_bytes.fetch_sub(bytes, std::memory_order_relaxed); }

// True when a file holding `blocks` cached blocks must give one up.
[[nodiscard]] inline bool SidecarCacheOver(size_t blocks) noexcept {
    return blocks > XStoreTunables::SIDECAR_CACHE_MIN_BLOCKS &&
           (blocks > XStoreTunables::SIDECAR_CACHE_MAX_BLOCKS ||
            g_sidecar_cache_bytes.load(std::memory_order_relaxed) > g_sidecar_cache_budget.load(std::memory_order_relaxed));
}

} // namespace xstore

// Tests only: replaces the budget (restore xstore::SidecarCacheDefaultBudget() afterwards).
inline void SetSidecarCacheBudgetForTests(size_t bytes) noexcept {
    xstore::g_sidecar_cache_budget.store(bytes, std::memory_order_relaxed);
}
