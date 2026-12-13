// A frozen database and a raw database must answer every read identically.
#include <gtest/gtest.h>

#include <fcntl.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <tuple>

#include "include/DataStructs/FileRangeLock.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "XStoreFrozenTestSupport.h"

using namespace xstore_frozen_test;

namespace {

class XStoreFrozenReadTest : public XStoreFrozenFixture {};

TEST_F(XStoreFrozenReadTest, EveryReadAnswersTheSameFrozenAndRaw) {
    const uint64_t disk_before = DiskBytes("FROZENDB");
    FreezeFrozenDb();
    EXPECT_LT(DiskBytes("FROZENDB") * 2, disk_before) << "the rows are repetitive: the frozen database takes at most half the disk";
    ExpectAllProbesEqual();
}

// A kernel that read a row it did not ask for would read 0xA5 in a decoded chunk, so the frozen answers would differ from the raw ones.
TEST_F(XStoreFrozenReadTest, EveryReadAnswersTheSameFrozenAndRawWithUnrequestedRowsPoisoned) {
    FreezeFrozenDb();
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(true);
    ExpectAllProbesEqual();
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(false);
}

// The lazy answer of every probe equals the answer when every row of every chunk is requested before the body runs (what a scan did before the handle).
TEST_F(XStoreFrozenReadTest, EveryProbeAnswersTheSameLazyAndEager) {
    FreezeFrozenDb();
    for (const xstore::scanlock::Config &config : ScanConfigs()) {
        xstore::scanlock::Set(config);
        for (const auto &[name, probe] : Probes()) {
            xstore::scanlock::SetEagerRowsForTests(true);
            const std::string eager = probe("FROZENDB");
            xstore::scanlock::SetEagerRowsForTests(false);
            const std::string lazy = probe("FROZENDB");
            EXPECT_TRUE(lazy == eager) << "probe " << name << " (parallel_threads " << config.parallel_threads << ", chunk_bytes " << config.chunk_bytes << ")";
        }
    }
    xstore::scanlock::Set(xstore::scanlock::Config{});
}

TEST_F(XStoreFrozenReadTest, ADatabaseThatWasFrozenAndThawedAnswersAsBefore) {
    FreezeFrozenDb();
    const XStore_Proto::Freeze_REP thawed = store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    EXPECT_GT(thawed.blockschanged(), 0u) << thawed.status();
    EXPECT_FALSE(xstore::frozen::FreezeRegistry::Any());
    ExpectAllProbesEqual();
}

// A Sum over whole zone-map blocks is answered from the zone map: nothing is advised and no frozen block is decoded. (ROW_COUNT 40000 = two whole blocks of
// 16384 rows and a partial third.) The raw database advises nothing either.
TEST_F(XStoreFrozenReadTest, ASumOverWholeZoneMapBlocksDecodesAndAdvisesNothing) {
    FreezeFrozenDb();
    const unsigned long long last = T0 + 2 * 16384 - 1;
    xstore::scanlock::Set(xstore::scanlock::Config{});
    for (const char *db : {"FROZENDB", "RAWDB"}) {
        const uint64_t decoded = xstore::frozen::MaterializedBlocksForTests(), advised = xstore::scanlock::AdvisedBytesForTests();
        XStore_Proto::Sum_REP rep;
        store->SumAggregate(T0, last, db, 1, &rep);
        EXPECT_EQ(xstore::frozen::MaterializedBlocksForTests(), decoded) << db;
        EXPECT_EQ(xstore::scanlock::AdvisedBytesForTests(), advised) << db << " (if this fails because a block has no zone-map stats yet, the fixture is incomplete: fix the fixture, do not weaken the test)";
        EXPECT_EQ(rep.opstatus(), "SUCCESS") << rep.opstatus();
    }
}

// A Sum over a range cut inside the first and last blocks scans only those two end blocks: at most their freeze blocks are decoded (2 x 8), against all
// of the range's blocks when every row of the chunk is requested up front (the eager reference).
TEST_F(XStoreFrozenReadTest, ASumOverACutRangeDecodesOnlyTheEndBlocks) {
    FreezeFrozenDb();
    xstore::scanlock::Set(xstore::scanlock::Config{});
    const unsigned long long a = T0 + 100, b = T0 + 2 * 16384 + 5000;
    XStore_Proto::Sum_REP lazy_rep, eager_rep, raw_rep;
    uint64_t before = xstore::frozen::MaterializedBlocksForTests();
    store->SumAggregate(a, b, "FROZENDB", 1, &lazy_rep);
    const uint64_t lazy = xstore::frozen::MaterializedBlocksForTests() - before;
    xstore::scanlock::SetEagerRowsForTests(true);
    before = xstore::frozen::MaterializedBlocksForTests();
    store->SumAggregate(a, b, "FROZENDB", 1, &eager_rep);
    const uint64_t eager = xstore::frozen::MaterializedBlocksForTests() - before;
    xstore::scanlock::SetEagerRowsForTests(false);
    store->SumAggregate(a, b, "RAWDB", 1, &raw_rep);
    EXPECT_LE(lazy, 16u + 8u) << "two end blocks of 8 freeze blocks (the cut blocks' neighbours inside a chunk are not asked for)";
    EXPECT_LT(lazy, eager);
    EXPECT_EQ(lazy_rep.SerializeAsString(), raw_rep.SerializeAsString());
    EXPECT_EQ(eager_rep.SerializeAsString(), raw_rep.SerializeAsString());
}

TEST_F(XStoreFrozenReadTest, TheCommandHonoursMaxBlocksTheYearAndAMissingDb) {
    XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, false, 3);
    EXPECT_EQ(rep.blockschanged(), 3u) << rep.status();
    EXPECT_GT(rep.diskbytesbefore(), rep.diskbytesafter());
    rep = store->FreezeDatabase("frozendb", YEAR + 1, false, 0);   // no such year file: nothing visited
    EXPECT_EQ(rep.blockschanged(), 0u);
    EXPECT_EQ(rep.diskbytesbefore(), 0u);
    rep = store->FreezeDatabase("NOSUCHDB", 0, false, 0);
    EXPECT_NE(rep.status().find("[WARNING]"), std::string::npos) << rep.status();
    ExpectAllProbesEqual();   // a partly frozen year answers the same too
}

// A reader that does not know about frozen blocks must fail visibly, not return plausible rows: the first slot of a frozen block's range is not a live row
// for the database's real layout (plan amendment E1: checked with LiveAndSane on the bytes in the file).
TEST_F(XStoreFrozenReadTest, ARawReadOfAFrozenBlockSeesTheMagicNotARow) {
    FreezeFrozenDb();
    const std::string path = YearFile("FROZENDB");
    const auto map = xstore::frozen::FreezeRegistry::Instance().Find(path);
    ASSERT_NE(map, nullptr);
    const uint64_t block = map->NextFrozenAtOrAfter(0);
    ASSERT_LT(block, map->block_count());
    std::ifstream in(path, std::ios::binary);
    in.seekg(static_cast<std::streamoff>(map->geometry().ByteOffset(block)));
    std::string slot(ROW_LENGTH, '\0');
    in.read(slot.data(), ROW_LENGTH);
    ASSERT_TRUE(in.good());
    EXPECT_EQ(static_cast<uint8_t>(slot[0]), xstore::frozen::BLOCK_MAGIC);
    const auto layout = DynamicLayout(ROW_LENGTH);
    ASSERT_NE(layout, nullptr);
    EXPECT_FALSE(layout->LiveAndSane(slot.data())) << "a raw reader would take the image for a row";
}

// Plan amendment D2: the live widen finds data with SEEK_DATA; a frozen block's punched tail is a hole, but its rows are there (in the image).
TEST_F(XStoreFrozenReadTest, ALiveWidenOverFrozenBlocksFoldsEveryRow) {
    FreezeFrozenDb();
    uint64_t folded[2] = {0, 0};
    int i = 0;
    for (const char *db : {"RAWDB", "FROZENDB"}) {
        const std::string base = BasePath(db);
        const uint32_t width = XStore::GetOrOpenZoneMap(base, YEAR, ROW_LENGTH).TrackedColumnCount() + 16;
        XStore::LiveWidenStats stats;
        EXPECT_EQ(store->LiveWidenOneYear(base, YEAR, ROW_LENGTH, width, true, true, nullptr, &stats), XStore::LiveWidenResult::kDone) << db;
        folded[i++] = stats.rows_folded;
    }
    EXPECT_GT(folded[0], ROW_COUNT / 2);
    EXPECT_EQ(folded[1], folded[0]) << "rows of frozen blocks were marked folded without being folded";
    ExpectAllProbesEqual();   // the aggregates and FindByValue answer from the widened indexes
}

// Plan amendment D6: the catalog index's bitmap build reads the year through the frozen-aware scan.
TEST_F(XStoreFrozenReadTest, ABitmapBuildOverAFrozenYearEqualsTheBuildOfTheRawYear) {
    FreezeFrozenDb();
    for (const char *db : {"RAWDB", "FROZENDB"}) {
        const std::string base = BasePath(db);
        const uint32_t tracked = XStore::GetOrOpenCatIdx(base, YEAR, ROW_LENGTH).TrackedColumnCount();
        EXPECT_TRUE(store->BuildOneYearBitmapSection(base, YEAR, ROW_LENGTH, tracked)) << db;
        EXPECT_TRUE(XStore::GetOrOpenCatIdx(base, YEAR, ROW_LENGTH).HasBitmapSection()) << db;
    }
    ExpectAllProbesEqual();   // FindByValue answers from the bitmap candidates
}

// The indexer's and the WAL's read-back (FoldStoredRows) of frozen rows: folding the same rows again into both databases' indexes keeps them equal.
TEST_F(XStoreFrozenReadTest, FoldStoredRowsReadsFrozenRows) {
    FreezeFrozenDb();
    const auto layout = DynamicLayout(ROW_LENGTH);
    ASSERT_NE(layout, nullptr);
    const uint64_t first_row = T0 - static_cast<unsigned long long>(TimeStruct(static_cast<std::time_t>(T0), XStore_Proto::SECOND).first_epoch);
    for (const char *db : {"RAWDB", "FROZENDB"}) {
        const std::string base = BasePath(db);
        const std::string path = YearFile(db);
        const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
        ASSERT_GE(fd, 0);
        {
            const ZoneMapFile::Pin zmap = XStore::PinZoneMap(base, YEAR, ROW_LENGTH);
            const CatIdxFile::Pin catidx = XStore::PinCatIdx(base, YEAR, ROW_LENGTH);
            FileRangeLockGuard lock(path, first_row * ROW_LENGTH, ROW_COUNT * ROW_LENGTH, FileRangeLock::LockType::READ);
            EXPECT_TRUE(XStore::FoldStoredRows(fd, path, *layout, zmap->TrackedColumnCount(), catidx->TrackedColumnCount(), {{first_row, ROW_COUNT}},
                                               *zmap, *catidx))
                << db;
        }
        close(fd);
    }
    ExpectAllProbesEqual();
}

// The spec's typed layouts: declared columns (narrowed storage, an inline string) with null cells, frozen and raw, answer the same.
class XStoreFrozenTypedReadTest : public XStoreFrozenFixture {
protected:
    bool Typed() const override { return true; }
};

TEST_F(XStoreFrozenTypedReadTest, EveryReadAnswersTheSameFrozenAndRawWithTypedRowsAndNulls) {
    FreezeFrozenDb();
    ExpectAllProbesEqual();
}

// A kernel that read a row it did not ask for would read 0xA5 in a decoded chunk, so the frozen answers would differ from the raw ones.
TEST_F(XStoreFrozenTypedReadTest, EveryReadAnswersTheSameFrozenAndRawWithUnrequestedRowsPoisonedTyped) {
    FreezeFrozenDb();
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(true);
    ExpectAllProbesEqual();
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(false);
}

// The lazy answer of every probe equals the answer when every row of every chunk is requested before the body runs (what a scan did before the handle).
TEST_F(XStoreFrozenTypedReadTest, EveryProbeAnswersTheSameLazyAndEagerTyped) {
    FreezeFrozenDb();
    for (const xstore::scanlock::Config &config : ScanConfigs()) {
        xstore::scanlock::Set(config);
        for (const auto &[name, probe] : Probes()) {
            xstore::scanlock::SetEagerRowsForTests(true);
            const std::string eager = probe("FROZENDB");
            xstore::scanlock::SetEagerRowsForTests(false);
            const std::string lazy = probe("FROZENDB");
            EXPECT_TRUE(lazy == eager) << "probe " << name << " (parallel_threads " << config.parallel_threads << ", chunk_bytes " << config.chunk_bytes << ")";
        }
    }
    xstore::scanlock::Set(xstore::scanlock::Config{});
}

// A value no row holds: the bloom rules out every block, so FindByValue touches no row. Frozen, it decodes nothing; and the raw run shows the bloom
// really pruned (advised far less than the region), so this test cannot pass for the wrong reason.
TEST_F(XStoreFrozenTypedReadTest, AFindByValueOfAnAbsentValueDecodesNoFrozenBlock) {
    FreezeFrozenDb();
    const XStore_Proto::FData target = FDouble(-98765.4321);
    const auto run = [&](const char *db) {
        std::string buffer;
        store->FindByValue(T0, T0 + ROW_COUNT - 1, db, 0, target, XStoreTunables::STREAMED_QUERY_CHUNK_SIZE_BYTES,
                           [&](std::string &&chunk, bool) { buffer += chunk; });
        return buffer;
    };
    for (const xstore::scanlock::Config &config : ScanConfigs()) {
        xstore::scanlock::Set(config);
        uint64_t advised = xstore::scanlock::AdvisedBytesForTests();
        const std::string raw = run("RAWDB");
        const uint64_t raw_advised = xstore::scanlock::AdvisedBytesForTests() - advised;
        ASSERT_LT(raw_advised, ROW_COUNT * ROW_LENGTH / 4) << "the bloom must have pruned the raw scan; if not, the fixture has no bloom for column 0 and this test needs one built first";
        const uint64_t decoded = xstore::frozen::MaterializedBlocksForTests();
        advised = xstore::scanlock::AdvisedBytesForTests();
        const std::string frozen = run("FROZENDB");
        EXPECT_EQ(xstore::frozen::MaterializedBlocksForTests(), decoded) << "chunk_bytes " << config.chunk_bytes;
        EXPECT_EQ(xstore::scanlock::AdvisedBytesForTests() - advised, 0u) << "chunk_bytes " << config.chunk_bytes;
        EXPECT_EQ(frozen, raw);
    }
    xstore::scanlock::Set(xstore::scanlock::Config{});
}

// Review I1: no memory to decode a frozen block (here: every ReadBlock fails as if its allocation threw) is a read error on every path, never an
// exception (the background readers have no catch) and never absent rows.
TEST_F(XStoreFrozenReadTest, NoMemoryToDecodeIsAReadErrorNeverAnExceptionOrAbsentRows) {
    FreezeFrozenDb();
    const std::string base = BasePath("FROZENDB"), path = YearFile("FROZENDB");
    const uint64_t first_row = T0 - static_cast<unsigned long long>(TimeStruct(static_cast<std::time_t>(T0), XStore_Proto::SECOND).first_epoch);
    xstore::frozen::SetReadAllocationThrowsForTests(true);

    // The indexer's and the WAL writer's read-back.
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    ASSERT_GE(fd, 0);
    {
        const ZoneMapFile::Pin zmap = XStore::PinZoneMap(base, YEAR, ROW_LENGTH);
        const CatIdxFile::Pin catidx = XStore::PinCatIdx(base, YEAR, ROW_LENGTH);
        FileRangeLockGuard lock(path, first_row * ROW_LENGTH, ROW_COUNT * ROW_LENGTH, FileRangeLock::LockType::READ);
        EXPECT_FALSE(XStore::FoldStoredRows(fd, path, *DynamicLayout(ROW_LENGTH), zmap->TrackedColumnCount(), catidx->TrackedColumnCount(),
                                            {{first_row, ROW_COUNT}}, *zmap, *catidx));
    }
    close(fd);

    // The bitmap build abandons the year: no section that misses rows.
    const uint32_t tracked = XStore::GetOrOpenCatIdx(base, YEAR, ROW_LENGTH).TrackedColumnCount();
    EXPECT_TRUE(store->BuildOneYearBitmapSection(base, YEAR, ROW_LENGTH, tracked));
    EXPECT_FALSE(XStore::GetOrOpenCatIdx(base, YEAR, ROW_LENGTH).HasBitmapSection());

    // UnaryQuery: an error, not an absent row.
    XStore_Proto::UnaryQuery_REP unary;
    store->UnaryQuery(T0 + 5, "FROZENDB", &unary);
    EXPECT_NE(unary.querystatus().find("[ERROR]"), std::string::npos) << unary.querystatus();
    EXPECT_EQ(unary.data().fielddata_size(), 0);

    // BatchQuery: an error, which a later year's missing-file warning does not replace (review minor 5).
    XStore_Proto::BatchQuery_REQ req;
    req.set_dbname("FROZENDB");
    for (uint64_t i = 0; i < 50; ++i) req.add_timestamp(T0 + i);
    req.add_timestamp(T0 + 366ull * 86400);   // 2021: no year file
    const XStore_Proto::BatchQuery_REP batch = BatchQuery(*store, &req);
    EXPECT_NE(batch.querystatus().find("[ERROR]"), std::string::npos) << batch.querystatus();

    xstore::frozen::SetReadAllocationThrowsForTests(false);
    ExpectAllProbesEqual();   // nothing was damaged
}

// Review I2: a block the command could not freeze or thaw is an error, counted apart from the skipped ones, and the status says so.
TEST_F(XStoreFrozenReadTest, TheCommandReportsFailedBlocksAsErrors) {
    xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint point) { return point == xstore::frozen::FaultPoint::kDataWrite; });
    XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, false, 2);
    EXPECT_EQ(rep.blockschanged(), 0u);
    EXPECT_GT(rep.blocksfailed(), 0u);
    EXPECT_NE(rep.status().find("[ERROR]"), std::string::npos) << rep.status();
    EXPECT_GT(rep.diskbytesbefore(), 0u);
    EXPECT_GT(rep.diskbytesafter(), 0u);
    xstore::frozen::SetFaultHookForTests({});
    ExpectAllProbesEqual();   // an undone freeze leaves the rows as they were

    rep = store->FreezeDatabase("FROZENDB", 0, false, 4);
    ASSERT_EQ(rep.blockschanged(), 4u) << rep.status();
    EXPECT_EQ(rep.blocksfailed(), 0u);
    xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint point) { return point == xstore::frozen::FaultPoint::kDataWrite; });
    rep = store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    EXPECT_EQ(rep.blockschanged(), 0u);
    EXPECT_GT(rep.blocksfailed(), 0u);
    EXPECT_NE(rep.status().find("[ERROR]"), std::string::npos) << rep.status();
}

}  // namespace

namespace {

class FrozenMethodTest : public xstore_frozen_test::XStoreFrozenFixture,
                         public ::testing::WithParamInterface<std::tuple<xstore::frozen::Method, bool>> {
protected:
    bool Typed() const override { return std::get<1>(GetParam()); }
    xstore::frozen::Method Chosen() const { return std::get<0>(GetParam()); }

    // The bytes of the rows both databases were given.
    std::string RowBytes() {
        const TimeStruct ts(static_cast<std::time_t>(xstore_frozen_test::T0), XStore_Proto::SECOND);
        const off_t offset = static_cast<off_t>((xstore_frozen_test::T0 - static_cast<unsigned long long>(ts.first_epoch)) * xstore_frozen_test::ROW_LENGTH);
        std::string bytes(xstore_frozen_test::ROW_COUNT * xstore_frozen_test::ROW_LENGTH, '\0');
        const int fd = open(YearFile("FROZENDB").c_str(), O_RDONLY);
        EXPECT_GE(fd, 0);
        EXPECT_EQ(pread(fd, bytes.data(), bytes.size(), offset), static_cast<ssize_t>(bytes.size()));
        close(fd);
        return bytes;
    }
};

TEST_P(FrozenMethodTest, EveryReadAnswersAsOnRawDataAcrossARestartAndAThawRestoresTheBytes) {
    xstore::frozen::SetOfferedMethodsForTests(xstore::frozen::MethodBit(Chosen()));
    const std::string before = RowBytes();
    const XStore_Proto::Freeze_REP rep = FreezeFrozenDb();
    EXPECT_NE(rep.status().find(std::string("(") + xstore::frozen::MethodName(Chosen()) + " "), std::string::npos) << rep.status();
    ExpectAllProbesEqual();
    CrashAndRestartStore();
    ExpectAllProbesEqual();
    // A lost freeze map is rebuilt from the block headers: every method's header must be recognized.
    // Not asserted: a thaw during WAL replay may have removed it already.
    std::filesystem::remove(DbDir("FROZENDB") / (std::to_string(xstore_frozen_test::YEAR) + ".frz"));
    CrashAndRestartStore();
    const auto rebuilt = xstore::frozen::FreezeRegistry::Instance().Find(YearFile("FROZENDB"));
    ASSERT_NE(rebuilt, nullptr);
    EXPECT_GT(rebuilt->FrozenCount(), 0u) << "rebuilt from the block headers";
    ExpectAllProbesEqual();
    const XStore_Proto::Freeze_REP thawed = store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    EXPECT_NE(thawed.status().find("[INFO]"), std::string::npos) << thawed.status();
    EXPECT_TRUE(RowBytes() == before);
}

TEST_P(FrozenMethodTest, AJournalRecordOfThisMethodIsRedoneAtStart) {
    xstore::frozen::SetOfferedMethodsForTests(xstore::frozen::MethodBit(Chosen()));
    // Nothing left to replay: a row past the checkpoint would be written again after the restart and thaw the redone block.
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    struct Crash {};
    xstore::frozen::SetStepHookForTests([](xstore::frozen::Step step) {
        if (step == xstore::frozen::Step::kJournalWritten) throw Crash{};
    });
    EXPECT_THROW((void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/false, 1), Crash);
    xstore::frozen::SetStepHookForTests({});
    CrashAndRestartStore();
    const auto map = xstore::frozen::FreezeRegistry::Instance().Find(YearFile("FROZENDB"));
    ASSERT_NE(map, nullptr);
    EXPECT_EQ(map->FrozenCount(), 1u) << "the record was not redone";   // the data file was still raw: equal reads alone would not show it
    ExpectAllProbesEqual();
}

INSTANTIATE_TEST_SUITE_P(Methods, FrozenMethodTest,
                         ::testing::Combine(::testing::Values(xstore::frozen::Method::kZstdRows, xstore::frozen::Method::kShuffle,
                                                              xstore::frozen::Method::kColumns),
                                            ::testing::Bool()),
                         [](const auto &info) {
                             return std::string(xstore::frozen::MethodName(std::get<0>(info.param))) + (std::get<1>(info.param) ? "Typed" : "Dynamic");
                         });


class FrozenColumnDecodeTest : public xstore_frozen_test::XStoreFrozenFixture, public ::testing::WithParamInterface<bool> {
protected:
    bool Typed() const override { return GetParam(); }
};

// Single-column aggregates decode only their column: with everything else in the decoded copy poisoned, every answer still equals the raw one.
TEST_P(FrozenColumnDecodeTest, AggregatesDecodeOnlyTheirColumnAndAnswerAsOnRawData) {
    xstore::frozen::SetOfferedMethodsForTests(xstore::frozen::MethodBit(xstore::frozen::Method::kColumns));
    FreezeFrozenDb();
    const uint64_t before = xstore::frozen::PartialBlockDecodesForTests();
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(true);
    ExpectAllProbesEqual();
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(false);
    EXPECT_GT(xstore::frozen::PartialBlockDecodesForTests(), before);
}

INSTANTIATE_TEST_SUITE_P(UntypedAndTyped, FrozenColumnDecodeTest, ::testing::Bool());
}  // namespace
