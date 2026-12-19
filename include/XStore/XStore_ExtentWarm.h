#pragma once

#include <cstddef>
#include <string>

namespace xstore {

// Loads a file's extent map into the kernel's cache with FS_IOC_FIEMAP and returns the number of extents it reported (0 when the filesystem has no
// FIEMAP or the call fails). No file data is read or written. After a cache drop or a restart, the first cold read of each part of a file that has
// thousands of extents (a sparse year file grown in place) otherwise waits for an extent-tree block first, so it costs two dependent disk reads.
[[nodiscard]] size_t WarmExtentMap(int fd);

// WarmExtentMap over every "*.XSTORE" and "*.zmap" file directly in db_dir, logged with the time it took. XSTORE_EXTENT_WARM=0 turns it off.
// Returns the number of files warmed.
size_t WarmExtentMaps(const std::string &db_dir);

}  // namespace xstore
