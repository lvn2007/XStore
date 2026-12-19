#pragma once

#include <cstddef>
#include <cstdint>
#include <string>

namespace xstore {

// Loads a file's extent map into the kernel's cache with FS_IOC_FIEMAP and returns the number of extents it reported (0 when the filesystem has no
// FIEMAP or the call fails). No file data is read or written. After a cache drop or a restart, the first cold read of each part of a file that has
// thousands of extents (a sparse year file grown in place) otherwise waits for an extent-tree block first, so it costs two dependent disk reads.
[[nodiscard]] size_t WarmExtentMap(int fd);

// WarmExtentMap over every "*.XSTORE" and "*.zmap" file directly in db_dir, logged with the time it took (log: false for the periodic pass).
// XSTORE_EXTENT_WARM=0 turns it off. Returns the number of files warmed.
size_t WarmExtentMaps(const std::string &db_dir, bool log = true);

// The kernel drops cached extent maps under memory pressure and on drop_caches, also of open files (no ext4 call pins them), and one more FIEMAP pass
// restores them. The refresher thread repeats WarmExtentMaps over every database directory under data_store_dir every interval_seconds, at SCHED_IDLE,
// opening each file only for the call (about 0.8 ms of CPU per 1000 extents per pass, cached or not: raise the interval for a database with millions). A no-op when interval_seconds is 0, XSTORE_EXTENT_WARM=0, or it is running already. Stop waits for the pass in
// progress; call it with the other background threads, before XStore::Shutdown.
void StartExtentWarmThread(const std::string &data_store_dir, uint32_t interval_seconds);
void StopExtentWarmThread();
// Passes the refresher thread has finished since the process started.
[[nodiscard]] uint64_t ExtentWarmPasses();

// XSTORE_EXTENT_WARM_INTERVAL_SECONDS: null keeps the default (300); a decimal number up to a day, 0 = start-up warm-up only. false with a message
// that names the variable: the caller stops the start, as for the other XSTORE_ settings.
[[nodiscard]] bool ParseExtentWarmInterval(const char *value, uint32_t &seconds, std::string &error);

}  // namespace xstore
