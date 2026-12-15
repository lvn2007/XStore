#include "include/XStore/XStore_AutoFreezer.h"

#include <sys/stat.h>

#include <condition_variable>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <vector>

#include <spdlog/spdlog.h>

#include "include/XStore/XStore.h"
#include "include/XStore/XStore_FreezeMap.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_WalRing.h"

namespace xstore::frozen {
namespace {
constexpr int64_t SEC_NS = 1'000'000'000;

int64_t MtimeNs(const std::string &path) {
    struct stat st {};
    if (::stat(path.c_str(), &st) != 0) return 0;
    return static_cast<int64_t>(st.st_mtim.tv_sec) * SEC_NS + st.st_mtim.tv_nsec;
}

std::atomic<bool> &RingPressureHook() {
    static std::atomic<bool> hook{false};
    return hook;
}

struct Item {
    std::string db, path;
    uint32_t year;
};

// Digits only, within [low, high]; null leaves `out` as it is.
bool ParseNumber(const char *text, uint32_t low, uint32_t high, uint32_t &out) {
    if (text == nullptr) return true;
    if (*text == '\0') return false;
    uint64_t value = 0;
    for (const char *p = text; *p != '\0'; ++p) {
        if (*p < '0' || *p > '9') return false;
        value = value * 10 + static_cast<uint64_t>(*p - '0');
        if (value > high) return false;
    }
    if (value < low) return false;
    out = static_cast<uint32_t>(value);
    return true;
}
}  // namespace

bool ParseAutoFreezeSettings(const char *enabled, const char *idle, const char *duty, const char *interval, AutoFreezeSettings &out, std::string &error) {
    AutoFreezeSettings parsed;
    if (enabled != nullptr) {
        const std::string_view value(enabled);
        if (value != "0" && value != "1") {
            error = "XSTORE_AUTO_FREEZE=\"" + std::string(value) + "\": expected 0 or 1";
            return false;
        }
        parsed.enabled = value == "1";
    }
    if (!ParseNumber(idle, 1, 31'536'000, parsed.idle_seconds)) {
        error = "XSTORE_AUTO_FREEZE_IDLE_SECONDS=\"" + std::string(idle) + "\": expected an integer 1..31536000";
        return false;
    }
    if (!ParseNumber(duty, 1, 100, parsed.duty_percent)) {
        error = "XSTORE_AUTO_FREEZE_DUTY_PERCENT=\"" + std::string(duty) + "\": expected an integer 1..100";
        return false;
    }
    if (!ParseNumber(interval, 1, 86'400, parsed.interval_seconds)) {
        error = "XSTORE_AUTO_FREEZE_INTERVAL_SECONDS=\"" + std::string(interval) + "\": expected an integer 1..86400";
        return false;
    }
    out = parsed;
    return true;
}

void AutoFreezer::SetRingPressureForTests(bool pressure) { RingPressureHook().store(pressure); }

AutoFreezer::AutoFreezer(XStore &store, std::string data_store_dir, AutoFreezeSettings settings, AutoFreezeCounters *shared_counters)
    : store_(store), data_store_dir_(std::move(data_store_dir)), settings_(settings), counters_(shared_counters != nullptr ? *shared_counters : own_counters_) {}

PassResult AutoFreezer::RunOnce(int64_t now_ns, const SleepFn &sleep, const std::atomic<bool> &stop) {
    PassResult result;
    counters_.passes.fetch_add(1, std::memory_order_relaxed);
    std::vector<Item> work;
    std::error_code ec;
    for (const auto &db_entry : std::filesystem::directory_iterator(data_store_dir_, ec)) {
        if (!db_entry.is_directory(ec)) continue;
        const std::string db = db_entry.path().filename().string();
        if (!std::filesystem::exists(db_entry.path() / (db + ".CFG"), ec)) continue;   // the WAL directory and strays have no .CFG
        std::error_code files_ec;
        for (const auto &file : std::filesystem::directory_iterator(db_entry.path(), files_ec)) {
            if (file.path().extension() != ".XSTORE") continue;
            const std::optional<unsigned short> year = YearOfStem(file.path().stem().string());
            if (!year) continue;
            const std::string path = file.path().string();
            const auto done = last_done_.find(path);
            switch (JudgeYear(now_ns, MtimeNs(path), done == last_done_.end() ? 0 : done->second, settings_.idle_seconds)) {
                case YearVerdict::kBusy: counters_.years_busy.fetch_add(1, std::memory_order_relaxed); break;
                case YearVerdict::kDone: counters_.years_done.fetch_add(1, std::memory_order_relaxed); break;
                case YearVerdict::kFreeze: work.push_back({db, path, *year}); break;
            }
        }
    }
    while (!work.empty() && !stop.load(std::memory_order_relaxed)) {
        std::vector<Item> again;
        for (const Item &item : work) {
            if (stop.load(std::memory_order_relaxed)) return result;
            if (walring::RingPressure() || RingPressureHook().load()) {
                result.paused_by_ring = true;
                counters_.ring_pauses.fetch_add(1, std::memory_order_relaxed);
                return result;
            }
            if (const std::shared_ptr<FreezeMap> map = FreezeRegistry::Instance().Find(item.path);
                map && map->FrozenCount() != 0 && map->total_rows() != FileRowCount(item.path, map->geometry().row_length)) {
                counters_.years_grown.fetch_add(1, std::memory_order_relaxed);
                if (warned_grown_.insert(item.path).second) {
                    spdlog::warn("[AUTO FREEZE] - {} grew since it was frozen; its new part is compressed after a restart", item.path);
                }
                continue;
            }
            const auto begin = std::chrono::steady_clock::now();
            const XStore_Proto::Freeze_REP rep = store_.FreezeDatabase(item.db, item.year, false, settings_.blocks_per_visit);
            const auto took = std::chrono::steady_clock::now() - begin;
            ++result.visits;
            counters_.visits.fetch_add(1, std::memory_order_relaxed);
            result.blocks_frozen += rep.blockschanged();
            counters_.blocks_frozen.fetch_add(rep.blockschanged(), std::memory_order_relaxed);
            if (rep.blocksfailed() != 0) {
                ++result.failures;
                counters_.failures.fetch_add(1, std::memory_order_relaxed);
                spdlog::error("[AUTO FREEZE] - {} year {}: {}", item.db, item.year, rep.status());
                last_done_[item.path] = MtimeNs(item.path);   // no retry loop: it is tried again only after somebody writes to the file
            } else if (rep.status().find("widening is pending") != std::string::npos) {
                counters_.widen_waits.fetch_add(1, std::memory_order_relaxed);
            } else if (rep.blockschanged() >= settings_.blocks_per_visit) {
                again.push_back(item);
            } else {
                last_done_[item.path] = MtimeNs(item.path);   // the freezer's own writes moved it
            }
            sleep(std::chrono::duration_cast<std::chrono::nanoseconds>(DutySleep(took, settings_.duty_percent)));
        }
        work = std::move(again);
    }
    return result;
}

namespace {
struct ThreadState {
    std::mutex mutex;
    std::condition_variable wake;
    bool stop = false;
    std::thread thread;
    std::atomic<bool> started{false};
    AutoFreezeCounters counters;   // the thread's passes count here; they stay readable after it stopped
};
ThreadState &State() {
    static ThreadState state;
    return state;
}
}  // namespace

void StartAutoFreezerThread(const std::string &data_store_dir, const AutoFreezeSettings &settings) {
    ThreadState &state = State();
    if (!settings.enabled || state.started.exchange(true)) return;
    {
        std::lock_guard<std::mutex> lock(state.mutex);
        state.stop = false;
    }
    state.thread = std::thread([data_store_dir, settings]() {
        ThreadState &st = State();
        XStore store;   // one instance for this thread's lifetime, the convention of every worker and of the bitmap build thread
        AutoFreezer freezer(store, data_store_dir, settings, &st.counters);
        std::atomic<bool> stop_flag{false};
        const auto wait_for = [&](std::chrono::nanoseconds d) {
            std::unique_lock<std::mutex> lock(st.mutex);
            st.wake.wait_for(lock, d, [&] { return st.stop; });
            stop_flag.store(st.stop);
        };
        while (!stop_flag.load()) {
            try {
                const int64_t now_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
                const PassResult pass = freezer.RunOnce(now_ns, wait_for, stop_flag);
                if (pass.visits != 0 || pass.paused_by_ring) {
                    // the console shows warn and above: a pass that froze, failed or paused is what an operator should see
                    spdlog::log(pass.blocks_frozen != 0 || pass.failures != 0 || pass.paused_by_ring ? spdlog::level::warn : spdlog::level::info,
                                "[AUTO FREEZE] - pass: {} visit(s), {} block(s) frozen (total {}), {} failure(s){}", pass.visits, pass.blocks_frozen,
                                freezer.counters().blocks_frozen.load(), pass.failures, pass.paused_by_ring ? ", stopped: a WAL ring is under pressure" : "");
                }
            } catch (const std::exception &e) {
                spdlog::error("[AUTO FREEZE] - pass failed: {}", e.what());
            }
            wait_for(std::chrono::seconds(settings.interval_seconds));
        }
    });
}

void StopAutoFreezerThread() {
    ThreadState &state = State();
    {
        std::lock_guard<std::mutex> lock(state.mutex);
        state.stop = true;
    }
    state.wake.notify_all();
    if (state.thread.joinable()) state.thread.join();
    state.started.store(false);
}

const AutoFreezeCounters &AutoFreezerCounters() {
    return State().counters;
}

}  // namespace xstore::frozen
