// The automatic freezer: the policy functions, the settings, one pass over the frozen-block fixture's databases, and the thread.
#include <gtest/gtest.h>

#include <fcntl.h>
#include <sys/stat.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "include/XStore/XStore_AutoFreezer.h"
#include "XStoreFrozenTestSupport.h"

namespace {
using namespace xstore::frozen;
using namespace std::chrono_literals;
constexpr int64_t SEC = 1'000'000'000;

TEST(AutoFreezerPolicyTest, ABusyYearIsLeftAloneUntilItHasBeenQuietForTheIdleTime) {
    EXPECT_EQ(JudgeYear(10'000 * SEC, 9'000 * SEC, 0, 3600), YearVerdict::kBusy);       // quiet for 1000 s
    EXPECT_EQ(JudgeYear(10'000 * SEC, 6'400 * SEC, 0, 3600), YearVerdict::kFreeze);      // quiet for 3600 s exactly
    EXPECT_EQ(JudgeYear(10'000 * SEC, 1 * SEC, 0, 3600), YearVerdict::kFreeze);
}

TEST(AutoFreezerPolicyTest, AYearFinishedAtItsCurrentMtimeIsNotLookedAtAgain) {
    EXPECT_EQ(JudgeYear(10'000 * SEC, 1 * SEC, 1 * SEC, 3600), YearVerdict::kDone);
    EXPECT_EQ(JudgeYear(10'000 * SEC, 2 * SEC, 1 * SEC, 3600), YearVerdict::kFreeze) << "written since: its mtime moved";
    EXPECT_EQ(JudgeYear(10'000 * SEC, 9'999 * SEC, 1 * SEC, 3600), YearVerdict::kBusy);
}

TEST(AutoFreezerPolicyTest, AFutureMtimeIsBusyNotIdle) {
    EXPECT_EQ(JudgeYear(10'000 * SEC, 20'000 * SEC, 0, 3600), YearVerdict::kBusy);   // clock stepped back: never freeze on a negative age
}

TEST(AutoFreezerPolicyTest, TheDutyCycleSleepsInProportionToTheWork) {
    EXPECT_EQ(DutySleep(100ms, 20), 400ms);
    EXPECT_EQ(DutySleep(100ms, 50), 100ms);
    EXPECT_EQ(DutySleep(100ms, 100), 0ms);
    EXPECT_EQ(DutySleep(100ms, 0), 9900ms) << "0 is treated as 1 %";
    EXPECT_EQ(DutySleep(100ms, 250), 0ms) << "above 100 is 100 %";
}

TEST(AutoFreezerSettingsTest, UnsetMeansOnWithTheDefaults) {
    AutoFreezeSettings s;
    std::string error;
    ASSERT_TRUE(ParseAutoFreezeSettings(nullptr, nullptr, nullptr, nullptr, s, error));
    EXPECT_TRUE(s.enabled);
    ASSERT_TRUE(ParseAutoFreezeSettings("0", nullptr, nullptr, nullptr, s, error));
    EXPECT_FALSE(s.enabled) << "XSTORE_AUTO_FREEZE=0 turns it off";
    ASSERT_TRUE(ParseAutoFreezeSettings(nullptr, nullptr, nullptr, nullptr, s, error));
    EXPECT_EQ(s.idle_seconds, 3600u);
    EXPECT_EQ(s.duty_percent, 20u);
    EXPECT_EQ(s.interval_seconds, 60u);
}

TEST(AutoFreezerSettingsTest, ValuesAreParsedAndAnythingElseIsAnError) {
    AutoFreezeSettings s;
    std::string error;
    ASSERT_TRUE(ParseAutoFreezeSettings("1", "300", "50", "10", s, error));
    EXPECT_TRUE(s.enabled);
    EXPECT_EQ(s.idle_seconds, 300u);
    EXPECT_EQ(s.duty_percent, 50u);
    EXPECT_EQ(s.interval_seconds, 10u);
    for (const char *bad : {"yes", "2", "", "-1"}) EXPECT_FALSE(ParseAutoFreezeSettings(bad, nullptr, nullptr, nullptr, s, error)) << bad;
    EXPECT_FALSE(ParseAutoFreezeSettings("1", "0", nullptr, nullptr, s, error)) << "idle 0 would compress files being written";
    EXPECT_FALSE(ParseAutoFreezeSettings("1", nullptr, "0", nullptr, s, error));
    EXPECT_FALSE(ParseAutoFreezeSettings("1", nullptr, "101", nullptr, s, error));
    EXPECT_FALSE(ParseAutoFreezeSettings("1", nullptr, nullptr, "0", s, error));
    EXPECT_FALSE(error.empty());
}

int64_t MtimeNs(const std::string &path) {
    struct stat st {};
    EXPECT_EQ(::stat(path.c_str(), &st), 0);
    return static_cast<int64_t>(st.st_mtim.tv_sec) * SEC + st.st_mtim.tv_nsec;
}

void SetMtimeNs(const std::string &path, int64_t ns) {
    const timespec when = {static_cast<time_t>(ns / SEC), static_cast<long>(ns % SEC)};
    const timespec times[2] = {when, when};
    ASSERT_EQ(::utimensat(AT_FDCWD, path.c_str(), times, 0), 0);
}

class AutoFreezerTest : public xstore_frozen_test::XStoreFrozenFixture {
protected:
    void TearDown() override {
        StopAutoFreezerThread();
        AutoFreezer::SetRingPressureForTests(false);
        XStoreFrozenFixture::TearDown();
    }
    AutoFreezeSettings Settings() const {
        AutoFreezeSettings s;
        s.enabled = true;
        s.idle_seconds = 100;
        s.blocks_per_visit = 4;
        return s;
    }
    // Every year file quiet for `idle + 1` seconds at the injected "now", except RAWDB's, which is touched at "now" (busy): the oracle stays raw.
    int64_t Now() {
        const int64_t now = MtimeNs(YearFile("FROZENDB")) + 101 * SEC;
        SetMtimeNs(YearFile("RAWDB"), now);
        return now;
    }
    AutoFreezer::SleepFn Recorder() { return [this](std::chrono::nanoseconds d) { sleeps.push_back(d); }; }
    std::vector<std::chrono::nanoseconds> sleeps;
    std::atomic<bool> stop{false};
};

TEST_F(AutoFreezerTest, AnIdleYearIsFrozenAndABusyOneIsNot) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    const PassResult result = freezer.RunOnce(Now(), Recorder(), stop);
    EXPECT_GT(result.blocks_frozen, 0u);
    EXPECT_EQ(result.failures, 0u);
    const auto frozen_map = FreezeRegistry::Instance().Find(YearFile("FROZENDB"));
    ASSERT_NE(frozen_map, nullptr);
    EXPECT_GT(frozen_map->FrozenCount(), 0u);
    const auto raw_map = FreezeRegistry::Instance().Find(YearFile("RAWDB"));
    EXPECT_TRUE(raw_map == nullptr || raw_map->FrozenCount() == 0) << "the busy database was not touched";
    EXPECT_GE(freezer.counters().years_busy.load(), 1u);
    ExpectAllProbesEqual();
}

TEST_F(AutoFreezerTest, ThePassWorksInVisitsOfBlocksPerVisitAndSleepsInBetween) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    const PassResult result = freezer.RunOnce(Now(), Recorder(), stop);
    EXPECT_GT(result.visits, 1u) << "ROW_COUNT rows are more than 4 blocks";
    EXPECT_EQ(sleeps.size(), result.visits);
    for (const auto d : sleeps) EXPECT_GE(d.count(), 0);
}

TEST_F(AutoFreezerTest, AFinishedYearIsNotVisitedAgainUntilItIsWritten) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    const int64_t now = Now();
    (void)freezer.RunOnce(now, Recorder(), stop);
    const uint64_t visits_after_first = freezer.counters().visits.load();
    const PassResult second = freezer.RunOnce(now + 10 * SEC, Recorder(), stop);
    EXPECT_EQ(second.visits, 0u);
    EXPECT_EQ(freezer.counters().visits.load(), visits_after_first);
    EXPECT_GE(freezer.counters().years_done.load(), 1u);
}

TEST_F(AutoFreezerTest, AWriteThawsItsBlockAndTheYearIsFrozenAgainOnceItIsQuietAgain) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    (void)freezer.RunOnce(Now(), Recorder(), stop);
    const uint64_t frozen_before = FreezeRegistry::Instance().Find(YearFile("FROZENDB"))->FrozenCount();
    ASSERT_GT(frozen_before, 0u);
    ASSERT_EQ(SyncInsert(5, 123.0).find("[ERROR]"), std::string::npos);
    EXPECT_LT(FreezeRegistry::Instance().Find(YearFile("FROZENDB"))->FrozenCount(), frozen_before) << "the write thawed one block";
    const int64_t written = MtimeNs(YearFile("FROZENDB"));
    EXPECT_EQ(freezer.RunOnce(written + 10 * SEC, Recorder(), stop).visits, 0u) << "busy again";
    (void)freezer.RunOnce(written + 101 * SEC, Recorder(), stop);
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFile("FROZENDB"))->FrozenCount(), frozen_before);
}

TEST_F(AutoFreezerTest, AYearThatGrewAfterItWasFrozenIsSkippedAndCounted) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    (void)freezer.RunOnce(Now(), Recorder(), stop);
    ASSERT_GT(FreezeRegistry::Instance().Find(YearFile("FROZENDB"))->FrozenCount(), 0u);
    const std::string file = YearFile("FROZENDB");
    ASSERT_EQ(::truncate(file.c_str(), static_cast<off_t>(std::filesystem::file_size(file) + 4096 * 2048)), 0);   // the file grows
    const int64_t grown = MtimeNs(file);
    const PassResult result = freezer.RunOnce(grown + 101 * SEC, Recorder(), stop);
    EXPECT_EQ(result.visits, 0u);
    EXPECT_GE(freezer.counters().years_grown.load(), 1u);
}

TEST_F(AutoFreezerTest, StopEndsThePassBetweenVisits) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    stop.store(true);
    EXPECT_EQ(freezer.RunOnce(Now(), Recorder(), stop).visits, 0u);
}

TEST_F(AutoFreezerTest, ARingUnderPressureEndsThePass) {
    AutoFreezer freezer(*store, store->data_store_dir, Settings());
    AutoFreezer::SetRingPressureForTests(true);
    const PassResult result = freezer.RunOnce(Now(), Recorder(), stop);
    EXPECT_TRUE(result.paused_by_ring);
    EXPECT_EQ(result.visits, 0u);
}

// Inserts into both databases and range queries run while passes freeze FROZENDB in visits of one block: every acknowledged write reads back, and the
// two databases (RAWDB mostly stays raw) answer every probe alike afterwards.
TEST_F(AutoFreezerTest, InsertsAndQueriesDuringPassesLoseNothing) {
    AutoFreezeSettings s = Settings();
    s.blocks_per_visit = 1;
    AutoFreezer freezer(*store, store->data_store_dir, s);
    std::mutex expected_mutex;
    std::map<uint64_t, double> expected;   // row -> the value written last
    for (int round = 0; round < 12; ++round) {
        std::atomic<bool> writing{true};
        std::thread writers([&] {
            for (uint64_t i = 0; i < 40; ++i) {
                const uint64_t row = (static_cast<uint64_t>(round) * 977 + i * 1021) % xstore_frozen_test::ROW_COUNT;
                const double value = 1000.0 + static_cast<double>(round) * 100 + static_cast<double>(i);
                EXPECT_EQ(SyncInsert(row, value, "FROZENDB").find("[ERROR]"), std::string::npos);
                EXPECT_EQ(SyncInsert(row, value, "RAWDB").find("[ERROR]"), std::string::npos);
                std::lock_guard<std::mutex> lock(expected_mutex);
                expected[row] = value;
            }
            writing.store(false);
        });
        std::thread reader([&] {
            XStore own;   // one instance per thread
            while (writing.load()) {
                (void)xstore_test::RangeQuery(own, xstore_frozen_test::T0, xstore_frozen_test::T0 + 5000, "FROZENDB");
            }
        });
        const int64_t now = MtimeNs(YearFile("FROZENDB")) + 101 * SEC;
        SetMtimeNs(YearFile("RAWDB"), now + 100000 * SEC);
        (void)freezer.RunOnce(now, [](std::chrono::nanoseconds) {}, stop);
        writers.join();
        reader.join();
        std::lock_guard<std::mutex> lock(expected_mutex);
        for (const auto &[row, value] : expected) {
            EXPECT_EQ(FirstColumn(row), value) << "row " << row << " round " << round;
        }
    }
    ExpectAllProbesEqual();
}

TEST_F(AutoFreezerTest, TheThreadFreezesAnIdleYearAndStopsPromptly) {
    AutoFreezeSettings s = Settings();
    s.interval_seconds = 1;
    s.idle_seconds = 1;
    SetMtimeNs(YearFile("RAWDB"), MtimeNs(YearFile("RAWDB")) + 3600 * SEC);   // RAWDB stays "busy" (its mtime is in the future)
    std::this_thread::sleep_for(1100ms);                                       // FROZENDB's year file was just written: wait out the idle time
    StartAutoFreezerThread(store->data_store_dir, s);
    const auto deadline = std::chrono::steady_clock::now() + 60s;
    while (AutoFreezerCounters().blocks_frozen.load() == 0 && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(50ms);
    const auto before_stop = std::chrono::steady_clock::now();
    StopAutoFreezerThread();
    EXPECT_LT(std::chrono::steady_clock::now() - before_stop, 5s);
    EXPECT_GT(FreezeRegistry::Instance().Find(YearFile("FROZENDB"))->FrozenCount(), 0u);
    StopAutoFreezerThread();   // idempotent
    EXPECT_GT(AutoFreezerCounters().blocks_frozen.load(), 0u) << "the counters stay readable after the thread stopped";
    ExpectAllProbesEqual();
}
}  // namespace
