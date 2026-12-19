#include "include/XStore/XStore_ExtentWarm.h"
#include "include/Logger/Logger.h"

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>

#include <fcntl.h>
#include <linux/fiemap.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <unistd.h>

namespace xstore {

namespace {

constexpr uint32_t kExtentsPerCall = 1024;

constexpr size_t kBufferBytes = sizeof(fiemap) + kExtentsPerCall * sizeof(fiemap_extent);

}  // namespace

size_t WarmExtentMap(int fd) {
    // fiemap ends in a flexible array of extents: a raw buffer (operator new[] aligns it for fiemap).
    const auto raw = std::make_unique<std::byte[]>(kBufferBytes);
    auto *const fm = reinterpret_cast<fiemap *>(raw.get());
    size_t total = 0;
    uint64_t start = 0;
    for (;;) {
        std::memset(fm, 0, sizeof(*fm));
        fm->fm_start = start;
        fm->fm_length = FIEMAP_MAX_OFFSET - start;
        fm->fm_extent_count = kExtentsPerCall;
        if (ioctl(fd, FS_IOC_FIEMAP, fm) != 0 || fm->fm_mapped_extents == 0) break;
        const fiemap_extent &last = fm->fm_extents[fm->fm_mapped_extents - 1];
        total += fm->fm_mapped_extents;
        if ((last.fe_flags & FIEMAP_EXTENT_LAST) != 0) break;
        start = last.fe_logical + last.fe_length;
    }
    return total;
}

size_t WarmExtentMaps(const std::string &db_dir) {
    if (const char *env = std::getenv("XSTORE_EXTENT_WARM"); env != nullptr && std::strcmp(env, "0") == 0) return 0;
    const auto t0 = std::chrono::steady_clock::now();
    size_t files = 0, extents = 0;
    std::error_code ec;
    for (std::filesystem::directory_iterator it(db_dir, ec), end; !ec && it != end; it.increment(ec)) {
        const std::filesystem::path &path = it->path();
        const std::string ext = path.extension().string();
        if (ext != ".XSTORE" && ext != ".zmap") continue;
        const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
        if (fd < 0) continue;
        extents += WarmExtentMap(fd);
        close(fd);
        ++files;
    }
    if (files != 0) {
        const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
        spdlog::info("[INIT DB] - Loaded the extent maps of {} file(s) ({} extents) in {:.1f} ms", files, extents, ms);
    }
    return files;
}

}  // namespace xstore
