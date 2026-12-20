#pragma once
// Shared by the frozen-block suites: two databases that get the same rows (RAWDB stays raw, FROZENDB is frozen with the operator command), and a battery
// of reads whose answers must be byte-identical on both, under a sequential and a parallel scan configuration.
#include <gtest/gtest.h>

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "include/DataStructs/TimeStruct.h"
#include "include/XStore/XStore_FreezeMap.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_PendingMap.h"
#include "include/XStore/XStore_RowLayout.h"
#include "include/XStore/XStore_ScanLock.h"
#include "include/XStore/XStore_WalCheckpoint.h"
#include "include/XStore/XStore_WalRing.h"
#include "XStoreTestSupport.h"

namespace xstore_frozen_test {
using namespace xstore_test;

// 2020-06-15 03:52:32 UTC: row 14385152 of the 2020 file (its first row is 2020-01-01 00:00:00 UTC), = 878 zone-map blocks of 16384 128-byte rows,
// so the data starts on a zone-map block (and freeze block) boundary. SetUp asserts it.
constexpr unsigned long long T0 = 1592221952ULL;
constexpr unsigned short YEAR = 2020;
// A freeze block holds FREEZE_BLOCK_ROWS rows of 128 bytes: 2048 with 8 parts, 4096 with 4. The fixture is 20 freeze blocks less 960 rows (40000 rows with 8 parts),
// so every part count gives the same number of blocks (some tests freeze more than FREEZE_BATCH_BLOCKS of them) and the last block ends in holes.
constexpr uint64_t FREEZE_BLOCK_ROWS = 16384 / xstore::frozen::Geometry::PARTS;
constexpr uint64_t ROW_COUNT = 20 * FREEZE_BLOCK_ROWS - 960;   // zone-map blocks are 16384 rows each
constexpr short ROW_LENGTH = 128;

inline XStore_Proto::RowData RowOf(uint64_t i) {
    return MakeRow({FDouble(static_cast<double>(i % 100)), FUInt64(i / 50), FBytes(std::string(8, static_cast<char>('a' + i % 4)))});
}

// The typed (fixed-layout) variant: a declared double, a uint64 stored as uint16, an inline string, with null cells in the first two.
inline const std::vector<xstore::layout::ColumnSpec> TYPED_SCHEMA = {{xstore::layout::Kind::kDouble, xstore::layout::Storage::kDefault, 0},
                                                                     {xstore::layout::Kind::kUint64, xstore::layout::Storage::kUint16, 0},
                                                                     {xstore::layout::Kind::kString, xstore::layout::Storage::kInlineString, 8}};
inline XStore_Proto::RowData TypedRowOf(uint64_t i) {
    std::vector<XStore_Proto::FData> f = {FDouble(static_cast<double>(i % 100)), FUInt64(i / 50), FString(std::string(8, static_cast<char>('a' + i % 4)))};
    if (i % 13 == 0) f[0] = XStore_Proto::FData();   // null cells
    if (i % 7 == 0) f[1] = XStore_Proto::FData();
    return MakeRow(f);
}

// XSTORE_TEST_FREEZE_METHOD (zstd | shuffle | columns): the one method the frozen suites freeze with. Unset: all of them (the automatic choice).
// 0: any other value, which a suite's SetUp fails on.
inline uint8_t MethodsFromEnvironment() {
    const char *value = std::getenv("XSTORE_TEST_FREEZE_METHOD");
    if (value == nullptr) return xstore::frozen::ALL_METHODS;
    for (const xstore::frozen::Method method : xstore::frozen::METHODS) {
        if (std::string_view(value) == xstore::frozen::MethodName(method)) return xstore::frozen::MethodBit(method);
    }
    return 0;
}
constexpr const char *BAD_METHOD_MESSAGE = "XSTORE_TEST_FREEZE_METHOD must be zstd, shuffle or columns";

class XStoreFrozenFixture : public ::testing::Test {
protected:
    virtual bool Typed() const { return false; }   // true: both databases have TYPED_SCHEMA and TypedRowOf rows
    void SetUp() override {
        const uint8_t methods = MethodsFromEnvironment();
        ASSERT_NE(methods, 0) << BAD_METHOD_MESSAGE;
        xstore::frozen::SetOfferedMethodsForTests(methods);
        xstore::frozen::ForgetFreezeChoicesForTests();   // the last test's chosen method would skip every block of a narrower offer
        const TimeStruct ts(static_cast<std::time_t>(T0), XStore_Proto::SECOND);
        ASSERT_EQ(ts.year, YEAR);
        ASSERT_EQ((T0 - static_cast<unsigned long long>(ts.first_epoch)) % RowsPerBlock(ROW_LENGTH), 0u) << "T0 must start a zone-map block";
        scratch = std::make_unique<ScratchDir>("xstore_frozen");
        for (auto &shard : XStore::cfg_shards) shard.map.clear();
        xstore::frozen::FreezeRegistry::Instance().Clear();
        XStore::ClearLiveWidenRequestsForTests();   // another test's pending widen would refuse the freeze command
        store = std::make_unique<XStore>();
        for (const char *name : {"RAWDB", "FROZENDB"}) {
            if (Typed()) {
                ASSERT_NE(store->CreateDB(name, XStore_Proto::SECOND, ROW_LENGTH, 0, {}, TYPED_SCHEMA).createdbstatus().find("Created DB"), std::string::npos);
            } else {
                CreateTestDb(*store, name, XStore_Proto::SECOND, ROW_LENGTH);
            }
            for (uint64_t i = 0; i < ROW_COUNT; ++i) {
                if (i % 997 == 13) continue;   // holes inside the data
                XStore_Proto::UnaryInsert_REP rep;
                store->UnaryInsert(T0 + i, Typed() ? TypedRowOf(i) : RowOf(i), name, &rep, XStore_Proto::ASYNC);
            }
            WaitForWalDrained(*store, name, T0 + ROW_COUNT + 10);
        }
        // A deferred fold still pending puts a notice in the aggregates' and FindByValue's status: both databases must be fully indexed before
        // their answers are compared.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (xstore::PendingMaps::AnyPending()) {
            ASSERT_LT(std::chrono::steady_clock::now(), deadline) << "the deferred indexer did not fold the rows";
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
        }
    }
    void TearDown() override {
        xstore::scanlock::Set(xstore::scanlock::Config{});
        xstore::frozen::SetStepHookForTests({});
        xstore::frozen::SetFaultHookForTests({});
        xstore::frozen::SetReadAllocationThrowsForTests(false);
        xstore::frozen::SetOfferedMethodsForTests(xstore::frozen::ALL_METHODS);
        store.reset();
        xstore::frozen::FreezeRegistry::Instance().Clear();
    }

    // Freezes every freezable block of FROZENDB with the operator command.
    XStore_Proto::Freeze_REP FreezeFrozenDb() {
        XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, /*thaw=*/false, 0);
        EXPECT_GT(rep.blockschanged(), 0u) << rep.status();
        EXPECT_NE(rep.status().find("[INFO]"), std::string::npos) << rep.status();
        EXPECT_TRUE(xstore::frozen::FreezeRegistry::Any());
        return rep;
    }

    // The restart of the durability suites (plan amendment D8: as CleanRestartState in XStoreRebuildTest.cpp): the registries are dropped (the
    // process forgot everything) and InitDB runs again over the files.
    void RestartStore() {
        XStore::Shutdown();
        XStore::ResetShutdownForTests();
        xstore::frozen::FreezeRegistry::Instance().Clear();
        XStore::ClearZoneMapRegistryForTests();
        XStore::ClearCatIdxRegistryForTests();
        store->InitDB();
    }

    // A crash and a new process: no final checkpoint (every record past the last one replays), the poison and every in-memory map forgotten, then the
    // real start-up over the files.
    void CrashAndRestartStore() {
        XStore::WalSimulateRestartForTests();
        walring::Checkpointer::Instance().ClearPoisonForTests();
        xstore::frozen::FreezeRegistry::Instance().Clear();
        for (auto &shard : XStore::cfg_shards) shard.map.clear();
        store->InitDB();
    }

    // The persisted checkpoint of every ring file: what a restart would replay from.
    std::map<std::string, uint64_t> RingCheckpoints() const {
        std::map<std::string, uint64_t> checkpoints;
        for (const auto &entry : std::filesystem::directory_iterator(std::filesystem::path(store->data_store_dir) / "WAL")) {
            if (entry.path().extension() != ".WAL") continue;
            const int fd = open(entry.path().c_str(), O_RDONLY);
            walring::RingHeader header;
            if (fd >= 0 && walring::ReadBestHeader(fd, header)) checkpoints[entry.path().string()] = header.checkpoint_lsn;
            if (fd >= 0) close(fd);
        }
        EXPECT_FALSE(checkpoints.empty());
        return checkpoints;
    }

    // Column 0 of a row of FROZENDB that must exist.
    double FirstColumn(uint64_t row) {
        XStore_Proto::UnaryQuery_REP rep;
        store->UnaryQuery(T0 + row, "FROZENDB", &rep);
        EXPECT_GT(rep.data().fielddata_size(), 0) << "row " << row;
        return rep.data().fielddata_size() == 0 ? 0.0 : rep.data().fielddata(0).doubledata();
    }

    // A SYNC insert into `db`: its status.
    std::string SyncInsert(uint64_t row, double value, std::string_view db = "FROZENDB") {
        XStore_Proto::UnaryInsert_REP rep;
        store->UnaryInsert(T0 + row, MakeRow({FDouble(value), FUInt64(row), FBytes("oom")}), db, &rep, XStore_Proto::SYNC);
        return rep.insertstatus();
    }

    // The exact strings the store uses (its db_base_path and CachedYearFilePath): freeze maps and range locks are keyed by them (plan amendment F6).
    std::string BasePath(const char *db) const { return store->data_store_dir + "/" + db; }
    std::filesystem::path DbDir(const char *db) const { return BasePath(db); }
    std::string YearFile(const char *db) const { return BasePath(db) + "/" + std::to_string(YEAR) + ".XSTORE"; }

    // Bytes in the year files' data ranges. Not st_blocks: that also counts ext4's extent-tree block, which a file in more than four pieces needs.
    uint64_t DiskBytes(const char *db) {
        uint64_t total = 0;
        for (const auto &entry : std::filesystem::directory_iterator(DbDir(db))) {
            if (entry.path().extension() != ".XSTORE") continue;
            const int fd = open(entry.path().c_str(), O_RDONLY);
            EXPECT_GE(fd, 0) << entry.path();
            for (off_t data = lseek(fd, 0, SEEK_DATA), hole = 0; data >= 0; data = lseek(fd, hole, SEEK_DATA)) {
                hole = lseek(fd, data, SEEK_HOLE);
                total += static_cast<uint64_t>(hole - data);
            }
            close(fd);
        }
        return total;
    }

    // One answer per call, identical in form for both databases (the databases' names never appear in a reply).
    using Probe = std::function<std::string(const char *db)>;
    std::vector<std::pair<std::string, Probe>> Probes() {
        std::vector<std::pair<std::string, Probe>> probes;
        const auto range = [this](unsigned long long a, unsigned long long b) {
            return [this, a, b](const char *db) { return RangeQuery(*store, a, b, db).SerializeAsString(); };
        };
        probes.push_back({"range-all", range(T0, T0 + ROW_COUNT - 1)});
        probes.push_back({"range-from-mid-block", range(T0 + 4321, T0 + 30001)});
        probes.push_back({"range-one-row", range(T0 + 5000, T0 + 5000)});
        probes.push_back({"range-streamed", [this](const char *db) { return RangeQuery(*store, T0, T0 + ROW_COUNT - 1, db, true).SerializeAsString(); }});
        probes.push_back({"unary-queries", [this](const char *db) {
            std::string all;
            for (const uint64_t i : std::initializer_list<uint64_t>{0, 1, 13, FREEZE_BLOCK_ROWS - 1, FREEZE_BLOCK_ROWS, FREEZE_BLOCK_ROWS + 1, 16383, 16384, 30000, ROW_COUNT - 1}) {
                XStore_Proto::UnaryQuery_REP rep;
                store->UnaryQuery(T0 + i, db, &rep);
                all += rep.SerializeAsString() + "|";
            }
            return all;
        }});
        probes.push_back({"batch-query", [this](const char *db) {
            XStore_Proto::BatchQuery_REQ req;
            req.set_dbname(db);
            for (uint64_t i = 0; i < ROW_COUNT; i += 211) req.add_timestamp(T0 + i);
            return BatchQuery(*store, &req).SerializeAsString();
        }});
        // Above BATCH_QUERY_PARALLEL_PREAD_MIN_ROWS: the wave-parallel pread path.
        probes.push_back({"batch-query-dense", [this](const char *db) {
            XStore_Proto::BatchQuery_REQ req;
            req.set_dbname(db);
            for (uint64_t i = 0; i < ROW_COUNT; i += 3) req.add_timestamp(T0 + i);
            return BatchQuery(*store, &req).SerializeAsString();
        }});
        probes.push_back({"find-by-pattern", [this](const char *db) {
            std::string buffer;
            store->FindByPattern(T0, T0 + ROW_COUNT - 1, db, 2, "b%", XStore_Proto::PATTERN_LIKE, false, XStoreTunables::STREAMED_QUERY_CHUNK_SIZE_BYTES,
                                 [&](std::string &&chunk, bool) { buffer += chunk; });
            return buffer;
        }});
        probes.push_back({"other-aggregates", [this](const char *db) {
            const unsigned long long a = T0 + 100, b = T0 + ROW_COUNT - 100;
            std::string all;
            { XStore_Proto::Avg_REP rep; store->AvgAggregate(a, b, db, 0, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::Variance_REP rep; store->VarianceAggregate(a, b, db, 0, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::Stddev_REP rep; store->StddevAggregate(a, b, db, 1, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::Exists_REP rep; store->ExistsAggregate(a, b, db, 1, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::Ohlc_REP rep; store->OhlcAggregate(a, b, db, 0, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::Percentile_REP rep; store->PercentileAggregate(a, b, db, 1, 0.9, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::DistinctCount_REP rep; store->DistinctCountAggregate(a, b, db, 1, &rep); all += rep.SerializeAsString() + "|"; }
            { XStore_Proto::TopK_REP rep; store->TopKAggregate(a, b, db, 0, 3, &rep); all += rep.SerializeAsString() + "|"; }
            return all;
        }});
        for (const bool partial : {false, true}) {
            const unsigned long long a = partial ? T0 + 7777 : T0, b = partial ? T0 + 35000 : T0 + ROW_COUNT - 1;
            const std::string suffix = partial ? "-partial" : "-all";
            probes.push_back({"min" + suffix, [this, a, b](const char *db) { XStore_Proto::Min_REP rep; store->MinAggregate(a, b, db, 0, &rep); return rep.SerializeAsString(); }});
            probes.push_back({"max" + suffix, [this, a, b](const char *db) { XStore_Proto::Max_REP rep; store->MaxAggregate(a, b, db, 0, &rep); return rep.SerializeAsString(); }});
            probes.push_back({"sum" + suffix, [this, a, b](const char *db) { XStore_Proto::Sum_REP rep; store->SumAggregate(a, b, db, 1, &rep); return rep.SerializeAsString(); }});
        }
        probes.push_back({"find-by-value", [this](const char *db) {
            const XStore_Proto::FData target = FDouble(42.0);
            std::string buffer;
            store->FindByValue(T0, T0 + ROW_COUNT - 1, db, 0, target, XStoreTunables::STREAMED_QUERY_CHUNK_SIZE_BYTES,
                               [&](std::string &&chunk, bool) { buffer += chunk; });
            return buffer;
        }});
        return probes;
    }

    // The two scan configurations the battery runs under: the sequential scan, and the parallel ones (aggregates cut into pieces, FindByValue's ordered
    // pieces) with pieces small enough that this 5 MB of rows really splits. Without the second, the parallel code would never meet a frozen block.
    static std::vector<xstore::scanlock::Config> ScanConfigs() {
        xstore::scanlock::Config sequential;
        sequential.parallel_threads = 1;
        xstore::scanlock::Config parallel;
        parallel.parallel_threads = 4;
        parallel.chunk_bytes = 1u << 20;
        parallel.piece_bytes = 2u << 20;
        parallel.ordered_piece_bytes = 2u << 20;
        xstore::scanlock::Config unchunked;   // chunking off: the whole range under one lock, read in FREEZE_SCAN_SLICE_BYTES slices when frozen
        unchunked.chunk_bytes = 0;
        unchunked.parallel_threads = 1;
        return {sequential, parallel, unchunked};
    }

    // Every probe on both databases, under both scan configurations: the answers must be byte-identical, and the raw ones must not be empty.
    void ExpectAllProbesEqual() {
        for (const xstore::scanlock::Config &config : ScanConfigs()) {
            xstore::scanlock::Set(config);
            for (const auto &[name, probe] : Probes()) {
                const std::string raw = probe("RAWDB"), frozen = probe("FROZENDB");
                // Not EXPECT_EQ: gtest's diff of two multi-MB strings takes minutes.
                const auto mismatch = std::mismatch(frozen.begin(), frozen.end(), raw.begin(), raw.end());
                EXPECT_TRUE(frozen == raw) << "probe " << name << " (parallel_threads " << config.parallel_threads << ", chunk_bytes " << config.chunk_bytes << "): sizes frozen " << frozen.size()
                                           << " raw " << raw.size() << ", first difference at byte " << (mismatch.first - frozen.begin());
                EXPECT_FALSE(raw.empty()) << "probe " << name << " must really return something";
            }
        }
        xstore::scanlock::Set(xstore::scanlock::Config{});
    }

    std::unique_ptr<ScratchDir> scratch;
    std::unique_ptr<XStore> store;
};

}  // namespace xstore_frozen_test
