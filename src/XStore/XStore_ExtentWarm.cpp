#include "include/XStore/XStore_ExtentWarm.h"
#include "include/Logger/Logger.h"

#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <thread>
#include <sched.h>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <string_view>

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

size_t WarmExtentMaps(const std::string &db_dir, bool log) {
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
    if (log && files != 0) {
        const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
        spdlog::info("[INIT DB] - Loaded the extent maps of {} file(s) ({} extents) in {:.1f} ms", files, extents, ms);
    }
    return files;
}

namespace {

struct RefresherState {
    std::mutex mutex;
    std::condition_variable wake;
    std::thread thread;
    bool stop = false;
    bool running = false;
    std::atomic<uint64_t> passes{0};
};

RefresherState &Refresher() {
    static RefresherState state;
    return state;
}

}  // namespace

void StartExtentWarmThread(const std::string &data_store_dir, uint32_t interval_seconds) {
    if (interval_seconds == 0) return;
    if (const char *env = std::getenv("XSTORE_EXTENT_WARM"); env != nullptr && std::strcmp(env, "0") == 0) return;
    RefresherState &st = Refresher();
    std::lock_guard<std::mutex> lock(st.mutex);
    if (st.running) return;
    st.running = true;
    st.stop = false;
    st.thread = std::thread([data_store_dir, interval_seconds]() {
        // Best-effort, as the stats thread: a pass that reloads evicted extent-tree blocks must never take a core from a request.
        sched_param sch{};
        if (sched_setscheduler(0, SCHED_IDLE, &sch) != 0) spdlog::warn("[EXTENT WARM] - Failed to set SCHED_IDLE, continuing at default scheduling priority");
        RefresherState &state = Refresher();
        for (;;) {
            {
                std::unique_lock<std::mutex> lock(state.mutex);
                if (state.wake.wait_for(lock, std::chrono::seconds(interval_seconds), [&] { return state.stop; })) return;
            }
            const auto t0 = std::chrono::steady_clock::now();
            size_t files = 0;
            std::error_code ec;
            for (std::filesystem::directory_iterator it(data_store_dir, ec), end; !ec && it != end; it.increment(ec)) {
                std::error_code dir_ec;
                if (it->is_directory(dir_ec)) files += WarmExtentMaps(it->path().string(), false);
            }
            const auto ms = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - t0).count();
            state.passes.fetch_add(1, std::memory_order_relaxed);
            // About 0.8 ms of CPU per 1000 extents even when they are cached (the kernel copies each one out); entries it had dropped add disk reads.
            spdlog::debug("[EXTENT WARM] - Pass over {} file(s): {:.1f} ms", files, ms);
        }
    });
}

void StopExtentWarmThread() {
    RefresherState &st = Refresher();
    std::thread joiner;
    {
        std::lock_guard<std::mutex> lock(st.mutex);
        if (!st.running) return;
        st.stop = true;
        joiner = std::move(st.thread);
    }
    st.wake.notify_all();
    joiner.join();
    std::lock_guard<std::mutex> lock(st.mutex);
    st.running = false;
}

uint64_t ExtentWarmPasses() { return Refresher().passes.load(std::memory_order_relaxed); }

bool ParseExtentWarmInterval(const char *value, uint32_t &seconds, std::string &error) {
    if (value == nullptr) return true;
    constexpr uint32_t kMaxSeconds = 86400;
    const std::string_view text(value);
    uint32_t parsed = 0;
    const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), parsed);
    if (text.empty() || ec != std::errc{} || end != text.data() + text.size() || parsed > kMaxSeconds) {
        error = "XSTORE_EXTENT_WARM_INTERVAL_SECONDS must be a whole number of seconds from 0 to 86400 (0: only at start), got \"" + std::string(text) + "\"";
        return false;
    }
    seconds = parsed;
    return true;
}

}  // namespace xstore
