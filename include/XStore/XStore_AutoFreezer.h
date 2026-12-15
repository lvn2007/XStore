#pragma once
// The automatic freezer (docs/superpowers/specs/2026-12-03-automatic-freezer-design.md): a background thread that compresses the blocks of year files
// that have not been written for a while, slowly, through the same XStore::FreezeDatabase the operator command uses. The rules that decide which year
// files to compress and how fast are pure functions here; the pass (AutoFreezer::RunOnce) and the thread follow.
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <string>
#include <unordered_map>
#include <unordered_set>

class XStore;

namespace xstore::frozen {

struct AutoFreezeSettings {
    bool enabled = true;   // on by default (2026-12-15); XSTORE_AUTO_FREEZE=0 turns it off
    uint32_t idle_seconds = 3600;
    uint32_t duty_percent = 20;
    uint32_t interval_seconds = 60;
    uint32_t blocks_per_visit = 16;
};

enum class YearVerdict { kFreeze, kBusy, kDone };

// mtime_ns and now_ns count nanoseconds since the epoch. last_done_mtime_ns: the mtime the year file had when a pass last finished it with nothing
// left to freeze (0: never). The freezer's own writes move the mtime, so the pass records it after its last visit; an mtime that still equals it
// means nobody else wrote since. A year whose mtime is in the future (a clock stepped back) is busy.
[[nodiscard]] constexpr YearVerdict JudgeYear(int64_t now_ns, int64_t mtime_ns, int64_t last_done_mtime_ns, uint32_t idle_seconds) {
    if (last_done_mtime_ns != 0 && mtime_ns == last_done_mtime_ns) return YearVerdict::kDone;
    const int64_t quiet_ns = now_ns - mtime_ns;
    return quiet_ns >= static_cast<int64_t>(idle_seconds) * 1'000'000'000LL ? YearVerdict::kFreeze : YearVerdict::kBusy;
}

// The sleep after a visit that took `took`: the work uses duty_percent of the time (0 counts as 1, above 100 as 100).
[[nodiscard]] constexpr std::chrono::nanoseconds DutySleep(std::chrono::nanoseconds took, uint32_t duty_percent) {
    const int64_t duty = std::clamp<int64_t>(duty_percent, 1, 100);
    return std::chrono::nanoseconds(took.count() * (100 - duty) / duty);
}

// The settings from the four environment variables (XSTORE_AUTO_FREEZE, _IDLE_SECONDS, _DUTY_PERCENT, _INTERVAL_SECONDS), each null when unset (the default
// stays). false with a message that names the variable: the caller stops the start, as for XSTORE_FREEZE_MIN_SAVING.
[[nodiscard]] bool ParseAutoFreezeSettings(const char *enabled, const char *idle, const char *duty, const char *interval, AutoFreezeSettings &out,
                                           std::string &error);

struct AutoFreezeCounters {
    std::atomic<uint64_t> passes{0}, visits{0}, blocks_frozen{0}, years_busy{0}, years_done{0}, years_grown{0}, widen_waits{0}, ring_pauses{0}, failures{0};
};

struct PassResult {
    uint64_t visits = 0, blocks_frozen = 0, failures = 0;
    bool paused_by_ring = false;
};

class AutoFreezer {
public:
    using SleepFn = std::function<void(std::chrono::nanoseconds)>;
    // shared_counters: where the counts go when they must outlive this object (the server's thread); null: the object's own.
    AutoFreezer(XStore &store, std::string data_store_dir, AutoFreezeSettings settings, AutoFreezeCounters *shared_counters = nullptr);
    // One pass over every database's year files. now_ns: the wall clock; sleep: called with the duty sleep after each visit; stop: polled between visits.
    // A year is visited blocks_per_visit blocks at a time, round robin with the others, until nothing is left to freeze in it; the pass ends early when
    // stop is set or a WAL ring is under pressure.
    PassResult RunOnce(int64_t now_ns, const SleepFn &sleep, const std::atomic<bool> &stop);
    [[nodiscard]] const AutoFreezeCounters &counters() const { return counters_; }
    // Tests: the pass behaves as if a WAL ring were under pressure.
    static void SetRingPressureForTests(bool pressure);

private:
    XStore &store_;
    std::string data_store_dir_;
    AutoFreezeSettings settings_;
    AutoFreezeCounters own_counters_;
    AutoFreezeCounters &counters_;
    std::unordered_map<std::string, int64_t> last_done_;   // year file path -> its mtime when a pass finished it
    std::unordered_set<std::string> warned_grown_;
};

// The server's one freezer thread (a no-op when settings.enabled is false or it was started already). It owns an XStore instance, runs a pass every
// interval_seconds, and logs one line per pass that did something. Stop waits for the block in progress; call it before the WAL writers stop.
void StartAutoFreezerThread(const std::string &data_store_dir, const AutoFreezeSettings &settings);
void StopAutoFreezerThread();
// The running (or last) thread's counters; all zero before the first start.
[[nodiscard]] const AutoFreezeCounters &AutoFreezerCounters();

}  // namespace xstore::frozen
