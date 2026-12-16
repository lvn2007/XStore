#pragma once

#include <atomic>
#include <cstdint>

// Counters of the MIN/MAX aggregates, read by tests only: how many zone-map blocks a MIN or MAX actually scanned (a block the
// zone map pruned does not count), and how often the bound taken from the zone map turned out unattainable and the walk was rerun
// without it. Relaxed adds; one per scanned block, which is a 2 MiB scan.
namespace xstore::selectstats {
inline std::atomic<uint64_t> blocks_scanned{0};
inline std::atomic<uint64_t> bound_reruns{0};
}  // namespace xstore::selectstats
