// A database with frozen blocks survives a restart: the .frz is loaded (or rebuilt), an interrupted freeze is redone before the WAL is replayed or anything
// reads the year, a year whose journal cannot be redone is failed with its acknowledged rows kept in the ring, and a removal takes the freeze files and
// maps with it, so a re-created year never meets them.
#include <gtest/gtest.h>

#include <atomic>
#include <cctype>
#include <filesystem>
#include <fstream>
#include <thread>

#include "include/XStore/XStore_FrozenFile.h"
#include "XStoreFrozenTestSupport.h"

using namespace xstore_frozen_test;
namespace fs = std::filesystem;
using xstore::frozen::FreezeRegistry;
using xstore::frozen::MapFor;

namespace {

constexpr unsigned long long NEXT_YEAR_TS = T0 + 366ULL * 86400;   // 2021-06-15 03:52:32 UTC

class XStoreFrozenRestartTest : public XStoreFrozenFixture {
protected:
    void TearDown() override {
        walring::Checkpointer::Instance().SetPausedForTests(false);
        walring::Checkpointer::Instance().ClearPoisonForTests();
        XStoreFrozenFixture::TearDown();
    }

    // A freeze file of FROZENDB (<year>.frz, <year>.fjr, frozen.marker): the only year of the fixture is 2020.
    fs::path FrozenDbFile(const char *name) const { return DbDir("FROZENDB") / name; }
    std::string CfgFile() const { return BasePath("FROZENDB") + "/FROZENDB.CFG"; }
    std::string YearFileOf(const char *db, unsigned year) const { return BasePath(db) + "/" + std::to_string(year) + ".XSTORE"; }

    // "Crash" a freeze after its journal record is durable, before the data file is touched: the record holds every unfrozen block of the first batch
    // that has one.
    void CrashAFreeze() {
        xstore::frozen::SetStepHookForTests([](xstore::frozen::Step step) {
            if (step == xstore::frozen::Step::kJournalWritten) throw std::runtime_error("crash");
        });
        EXPECT_THROW((void)store->FreezeDatabase("FROZENDB", 0, false, 0), std::runtime_error);
        xstore::frozen::SetStepHookForTests({});
        ASSERT_TRUE(fs::exists(FrozenDbFile("2020.fjr")));
        ASSERT_GT(fs::file_size(FrozenDbFile("2020.fjr")), 0u);
    }

    static std::string ReadFileBytes(const fs::path &path) {
        std::ifstream in(path, std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), {});
    }
    static void WriteFileBytes(const fs::path &path, const std::string &bytes) {
        std::ofstream out(path, std::ios::binary | std::ios::trunc);
        out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
    }

    // A database with 20 rows in each of the given years (one freeze block per year), SYNC so they are applied when this returns.
    void MakeSmallDb(const char *db, std::initializer_list<unsigned long long> first_timestamps) {
        CreateTestDb(*store, db, XStore_Proto::SECOND, ROW_LENGTH);
        for (const unsigned long long first : first_timestamps) {
            for (uint64_t i = 0; i < 20; ++i) Insert(db, first + i, static_cast<double>(i) + 0.5);
        }
    }
    void Insert(const char *db, unsigned long long ts, double value) {
        XStore_Proto::UnaryInsert_REP rep;
        store->UnaryInsert(ts, MakeRow({FDouble(value), FUInt64(1), FBytes("small")}), db, &rep, XStore_Proto::SYNC);
        ASSERT_NE(rep.insertstatus().find("[INFO]"), std::string::npos) << rep.insertstatus();
    }
    // Column 0 of the row, -1000 when it is absent.
    double Value(std::string_view db, unsigned long long ts) {
        XStore_Proto::UnaryQuery_REP rep;
        store->UnaryQuery(ts, db, &rep);
        return rep.data().fielddata_size() == 0 ? -1000.0 : rep.data().fielddata(0).doubledata();
    }
    void ExpectSmallRows(const char *db, unsigned long long first) {
        for (uint64_t i = 0; i < 20; ++i) EXPECT_EQ(Value(db, first + i), static_cast<double>(i) + 0.5) << db << " row " << i;
    }
    static uint64_t FrozenBlocksOf(const std::string &year_file) {
        const auto map = MapFor(year_file);
        return map ? map->FrozenCount() : 0;
    }
    // Every durability mode refuses an insert into a year a removal left blocked, and none creates its file.
    void ExpectUnaryInsertsBlocked(unsigned long long ts) {
        for (const auto mode : {XStore_Proto::SYNC, XStore_Proto::ASYNC, XStore_Proto::BYPASS}) {
            XStore_Proto::UnaryInsert_REP rep;
            store->UnaryInsert(ts, MakeRow({FDouble(3.0), FUInt64(1), FBytes("small")}), "FROZENDB", &rep, mode);
            EXPECT_NE(rep.insertstatus().find("[ERROR]"), std::string::npos) << mode << " " << rep.insertstatus();
            EXPECT_NE(rep.insertstatus().find(XStore::kYearBlockedText), std::string::npos) << mode << " " << rep.insertstatus();
        }
        EXPECT_FALSE(fs::exists(YearFile("FROZENDB"))) << "a new file would be read through the old map";
    }
    XStore_Proto::RemoveDBFiles_REP RemoveFiles(const char *db, std::initializer_list<const char *> names) {
        XStore_Proto::RemoveDBFiles_REQ req;
        req.set_dbname(db);
        for (const char *name : names) req.add_filename(name);
        return store->RemoveDBFiles(&req, db);
    }
};

TEST_F(XStoreFrozenRestartTest, AFrozenDatabaseAnswersTheSameAfterARestart) {
    FreezeFrozenDb();
    const uint64_t frozen = FrozenBlocksOf(YearFile("FROZENDB"));
    ASSERT_GT(frozen, 0u);
    RestartStore();
    EXPECT_EQ(FrozenBlocksOf(YearFile("FROZENDB")), frozen) << "the .frz was loaded, under the path the readers use";
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenRestartTest, ALostFrzFileIsRebuiltFromTheBlocksBecauseTheMarkerExists) {
    FreezeFrozenDb();
    const uint64_t frozen = FrozenBlocksOf(YearFile("FROZENDB"));
    ASSERT_TRUE(fs::exists(FrozenDbFile("frozen.marker")));
    ASSERT_TRUE(fs::remove(FrozenDbFile("2020.frz")));
    RestartStore();
    EXPECT_EQ(FrozenBlocksOf(YearFile("FROZENDB")), frozen) << "the map was rebuilt from the blocks";
    EXPECT_TRUE(fs::exists(FrozenDbFile("2020.frz"))) << "and saved again";
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenRestartTest, ADamagedFrzFileIsRebuiltFromTheBlocks) {
    FreezeFrozenDb();
    const uint64_t frozen = FrozenBlocksOf(YearFile("FROZENDB"));
    const std::string saved = ReadFileBytes(FrozenDbFile("2020.frz"));
    WriteFileBytes(FrozenDbFile("2020.frz"), "not a freeze map");
    RestartStore();
    EXPECT_EQ(FrozenBlocksOf(YearFile("FROZENDB")), frozen);
    EXPECT_EQ(ReadFileBytes(FrozenDbFile("2020.frz")).size(), saved.size()) << "saved again";
    ExpectAllProbesEqual();
}

// Thaws remove the .frz; a clean shutdown writes it back, so the next start loads it instead of reading every block.
TEST_F(XStoreFrozenRestartTest, ACleanShutdownWritesBackTheFrzAThawRemoved) {
    FreezeFrozenDb();
    const uint64_t frozen = FrozenBlocksOf(YearFile("FROZENDB"));
    ASSERT_NE(SyncInsert(5000, -1.0).find("[INFO]"), std::string::npos);   // thaws one block
    ASSERT_EQ(FrozenBlocksOf(YearFile("FROZENDB")), frozen - 1);
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());   // the thaw's journal record is live until the checkpointer settles it; the settle removes the .frz
    ASSERT_FALSE(fs::exists(FrozenDbFile("2020.frz")));
    XStore::Shutdown();
    EXPECT_TRUE(fs::exists(FrozenDbFile("2020.frz")));
    RestartStore();   // its Shutdown() is then a no-op
    EXPECT_EQ(FrozenBlocksOf(YearFile("FROZENDB")), frozen - 1);
    EXPECT_EQ(FirstColumn(5000), -1.0);
}

TEST_F(XStoreFrozenRestartTest, ADatabaseThatWasNeverFrozenIsNotScannedAtStartUp) {
    ASSERT_FALSE(fs::exists(FrozenDbFile("frozen.marker")));
    RestartStore();
    EXPECT_FALSE(FreezeRegistry::Any());
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFile("FROZENDB")), nullptr) << "no map: the year file was not opened for freeze recovery";
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenRestartTest, AnInterruptedFreezeIsRedoneBeforeTheFirstRead) {
    CrashAFreeze();
    CrashAndRestartStore();
    EXPECT_GT(FrozenBlocksOf(YearFile("FROZENDB")), 0u) << "the journalled freeze was completed by the recovery";
    EXPECT_EQ(fs::file_size(FrozenDbFile("2020.fjr")), 0u) << "and the journal cleared";
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    ExpectAllProbesEqual();
}

// The order of the start-up: a record still in the ring whose block is frozen by the time of the crash. Replayed before the map is loaded, it would be
// written raw over the image. Row 4096 is the first row of its freeze block, where the image's header lies.
TEST_F(XStoreFrozenRestartTest, ARingRecordOfAFrozenBlockIsReplayedAfterTheMapsAreLoaded) {
    constexpr uint64_t BLOCK_FIRST_ROW = 4096;
    FreezeFrozenDb();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    {
        const ScopedCheckpointerPause pause;
        ASSERT_NE(SyncInsert(BLOCK_FIRST_ROW, -1.0).find("[INFO]"), std::string::npos);
        ASSERT_NE(SyncInsert(BLOCK_FIRST_ROW, -1.0, "RAWDB").find("[INFO]"), std::string::npos);
        ASSERT_GT(store->FreezeDatabase("FROZENDB", 0, false, 0).blockschanged(), 0u) << "the thawed block is frozen again";
        CrashAndRestartStore();
    }
    EXPECT_EQ(FirstColumn(BLOCK_FIRST_ROW), -1.0);
    EXPECT_EQ(FirstColumn(BLOCK_FIRST_ROW + 1), 97.0) << "the rest of its block";
    ExpectAllProbesEqual();
}

// D1 at start-up: the journal cannot be redone. The year is failed, nothing is trimmed from the ring, and the acknowledged row is there after the next,
// successful, start.
TEST_F(XStoreFrozenRestartTest, AYearWhoseJournalCannotBeRedoneKeepsItsAcknowledgedRowInTheRing) {
    FreezeFrozenDb();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    const ScopedCheckpointerPause pause;
    const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
    ASSERT_NE(SyncInsert(5000, -7.0).find("[INFO]"), std::string::npos);
    {
        // The crash lost the apply's write to the data file (it was never synced): only the ring still has the row.
        const TimeStruct ts(static_cast<std::time_t>(T0), XStore_Proto::SECOND);
        const std::string zeros(ROW_LENGTH, '\0');
        const int fd = open(YearFile("FROZENDB").c_str(), O_WRONLY);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(pwrite(fd, zeros.data(), zeros.size(), static_cast<off_t>((T0 + 5000 - static_cast<unsigned long long>(ts.first_epoch)) * ROW_LENGTH)),
                  static_cast<ssize_t>(zeros.size()));
        close(fd);
    }
    CrashAFreeze();   // of the thawed block: its image does not hold the row either
    const uintmax_t journal_bytes = fs::file_size(FrozenDbFile("2020.fjr"));

    xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint point) { return point == xstore::frozen::FaultPoint::kDataWrite; });
    CrashAndRestartStore();   // InitDB does not abort
    xstore::frozen::SetFaultHookForTests({});
    const auto map = MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map && map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_FALSE(walring::Checkpointer::Instance().RunCycle());
    EXPECT_EQ(RingCheckpoints(), checkpoints) << "replay committed past a refused record";
    EXPECT_EQ(fs::file_size(FrozenDbFile("2020.fjr")), journal_bytes) << "the journal is kept";
    EXPECT_NE(SyncInsert(5001, -2.0).find("[ERROR]"), std::string::npos);

    CrashAndRestartStore();
    const auto recovered = MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(recovered);
    EXPECT_FALSE(recovered->failed());
    EXPECT_EQ(fs::file_size(FrozenDbFile("2020.fjr")), 0u);
    EXPECT_EQ(FirstColumn(5000), -7.0) << "the acknowledged row was replayed";
    EXPECT_EQ(FirstColumn(5002), 2.0);
}

// A redo that fails leaves its block registered frozen with no image under it. The index rebuild of that start must not take the block for an empty one
// and mark the indexes clean: the journal still holds its rows, and the next start would then trust indexes that miss them.
TEST_F(XStoreFrozenRestartTest, AFailedRedoLeavesTheYearsIndexesDirty) {
    CrashAFreeze();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    XStore::ClearZoneMapRegistryForTests();
    XStore::ClearCatIdxRegistryForTests();
    ASSERT_TRUE(fs::remove(FrozenDbFile("2020.zmap")));   // forces the rebuild
    ASSERT_TRUE(fs::remove(FrozenDbFile("2020.catidx")));
    const auto dirty = [this](const char *name, auto header) {
        std::ifstream in(FrozenDbFile(name), std::ios::binary);
        EXPECT_TRUE(in.read(reinterpret_cast<char *>(&header), sizeof header)) << name;
        return static_cast<uint32_t>(header.dirty);
    };

    xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint point) { return point == xstore::frozen::FaultPoint::kDataWrite; });
    CrashAndRestartStore();
    xstore::frozen::SetFaultHookForTests({});
    const auto map = MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map && map->failed());
    EXPECT_EQ(dirty("2020.zmap", ZoneMapFileHeader{}), 1u);
    EXPECT_EQ(dirty("2020.catidx", CatIdxFileHeader{}), 1u);

    XStore::ClearZoneMapRegistryForTests();
    XStore::ClearCatIdxRegistryForTests();
    CrashAndRestartStore();
    EXPECT_EQ(dirty("2020.zmap", ZoneMapFileHeader{}), 0u);
    EXPECT_EQ(dirty("2020.catidx", CatIdxFileHeader{}), 0u);
    ExpectAllProbesEqual();
}

// A database whose .CFG cannot be read has no row length: its journals cannot be redone, but they are not skipped.
TEST_F(XStoreFrozenRestartTest, AnUnreadableOrMissingCfgFailsTheYearsAndKeepsTheJournal) {
    FreezeFrozenDb();
    (void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    CrashAFreeze();
    const std::string cfg = ReadFileBytes(CfgFile());
    const std::string journal = ReadFileBytes(FrozenDbFile("2020.fjr"));
    std::string damaged = cfg;
    damaged.back() = static_cast<char>(damaged.back() ^ 0x5a);
    for (const bool missing : {false, true}) {
        SCOPED_TRACE(missing ? "missing .CFG" : "damaged .CFG");
        if (missing) {
            ASSERT_TRUE(fs::remove(CfgFile()));
        } else {
            WriteFileBytes(CfgFile(), damaged);
        }
        CrashAndRestartStore();
        const auto map = MapFor(YearFile("FROZENDB"));
        ASSERT_TRUE(map && map->failed());
        EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
        EXPECT_TRUE(ReadFileBytes(FrozenDbFile("2020.fjr")) == journal);
    }
    WriteFileBytes(CfgFile(), cfg);
    CrashAndRestartStore();
    EXPECT_EQ(fs::file_size(FrozenDbFile("2020.fjr")), 0u);
    ExpectAllProbesEqual();
}

// A frozen database whose .CFG is damaged and holds no journal: its years are failed all the same, so no replayed record is written raw into an image.
TEST_F(XStoreFrozenRestartTest, ADamagedCfgKeepsReplayOutOfTheImages) {
    FreezeFrozenDb();
    const std::string cfg = ReadFileBytes(CfgFile());
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    const ScopedCheckpointerPause pause;
    ASSERT_NE(SyncInsert(5000, -1.0).find("[INFO]"), std::string::npos);
    ASSERT_GT(store->FreezeDatabase("FROZENDB", 0, false, 0).blockschanged(), 0u);
    const std::string year_before = ReadFileBytes(FrozenDbFile("2020.frz"));
    std::string damaged = cfg;
    damaged.back() = static_cast<char>(damaged.back() ^ 0x5a);
    WriteFileBytes(CfgFile(), damaged);
    const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
    CrashAndRestartStore();
    EXPECT_EQ(RingCheckpoints(), checkpoints);
    EXPECT_TRUE(ReadFileBytes(FrozenDbFile("2020.frz")) == year_before);
    WriteFileBytes(CfgFile(), cfg);
    CrashAndRestartStore();
    EXPECT_EQ(FirstColumn(5000), -1.0);
    EXPECT_EQ(FirstColumn(5001), 1.0) << "the image the record belongs to was not written over";
}

TEST_F(XStoreFrozenRestartTest, AJournalOfAnEmptiedYearFileIsKeptAndTheYearFailed) {
    CrashAFreeze();
    const std::string journal = ReadFileBytes(FrozenDbFile("2020.fjr"));
    fs::resize_file(YearFile("FROZENDB"), 0);
    CrashAndRestartStore();
    const auto map = MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map && map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_TRUE(ReadFileBytes(FrozenDbFile("2020.fjr")) == journal);
}

// F4: a journal whose data file is gone is deleted at start-up, before an insert can create the year again.
TEST_F(XStoreFrozenRestartTest, AnOrphanJournalNeverReachesARecreatedYear) {
    CrashAFreeze();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    ASSERT_TRUE(fs::remove(YearFile("FROZENDB")));
    store->EvictFdForTests(YearFile("FROZENDB"));   // a new process holds no descriptor or mapping of the unlinked file
    store->EvictMappedFilesUnderPrefixForTests(BasePath("FROZENDB") + "/");
    fs::remove(FrozenDbFile("2020.zmap"));
    fs::remove(FrozenDbFile("2020.catidx"));
    WriteFileBytes(FrozenDbFile("2020.frz"), "orphan");
    WriteFileBytes(FrozenDbFile("2020.frz.tmp"), "orphan");
    RestartStore();
    EXPECT_FALSE(fs::exists(FrozenDbFile("2020.fjr")));
    EXPECT_FALSE(fs::exists(FrozenDbFile("2020.frz")));
    EXPECT_FALSE(fs::exists(FrozenDbFile("2020.frz.tmp")));
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    ASSERT_NE(SyncInsert(0, -3.0).find("[INFO]"), std::string::npos);
    RestartStore();
    EXPECT_EQ(Value("FROZENDB", T0), -3.0);
    EXPECT_EQ(Value("FROZENDB", T0 + 1), -1000.0) << "an old row came back";
}

TEST_F(XStoreFrozenRestartTest, AnIndexRebuildOverAFrozenYearAfterARestartAnswersTheSame) {
    FreezeFrozenDb();
    const uint64_t frozen = FrozenBlocksOf(YearFile("FROZENDB"));
    XStore::Shutdown();
    XStore::ResetShutdownForTests();
    FreezeRegistry::Instance().Clear();
    XStore::ClearZoneMapRegistryForTests();
    XStore::ClearCatIdxRegistryForTests();
    ASSERT_TRUE(fs::remove(FrozenDbFile("2020.zmap")));
    ASSERT_TRUE(fs::remove(FrozenDbFile("2020.catidx")));
    store->InitDB();
    EXPECT_TRUE(fs::exists(FrozenDbFile("2020.zmap")));
    EXPECT_TRUE(fs::exists(FrozenDbFile("2020.catidx")));
    EXPECT_EQ(FrozenBlocksOf(YearFile("FROZENDB")), frozen) << "the rebuild thaws nothing";
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenRestartTest, RemoveDBRemovesTheFreezeFilesAndForgetsTheMaps) {
    FreezeFrozenDb();
    ASSERT_TRUE(FreezeRegistry::Any());
    (void)store->RemoveDB("FROZENDB");
    EXPECT_FALSE(FreezeRegistry::Any());
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFile("FROZENDB")), nullptr);
    EXPECT_FALSE(fs::exists(DbDir("FROZENDB")));
    // F11: the same name again meets no old map.
    CreateTestDb(*store, "FROZENDB", XStore_Proto::SECOND, 64);
    Insert("FROZENDB", T0, 4.0);
    EXPECT_EQ(Value("FROZENDB", T0), 4.0);
    const XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, false, 0);
    EXPECT_NE(rep.status().find("[INFO]"), std::string::npos) << rep.status();
    EXPECT_EQ(Value("FROZENDB", T0), 4.0);
}

// D3: DropPrefix takes the removed database's directory only, not a database whose name starts with the same letters.
TEST_F(XStoreFrozenRestartTest, RemovingDb1LeavesDb10Frozen) {
    MakeSmallDb("DB1", {T0});
    MakeSmallDb("DB10", {T0});
    ASSERT_GT(store->FreezeDatabase("DB1", 0, false, 0).blockschanged(), 0u);
    ASSERT_GT(store->FreezeDatabase("DB10", 0, false, 0).blockschanged(), 0u);
    (void)store->RemoveDB("DB1");
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFileOf("DB1", 2020)), nullptr);
    EXPECT_GT(FrozenBlocksOf(YearFileOf("DB10", 2020)), 0u);
    ExpectSmallRows("DB10", T0);
    RestartStore();
    ExpectSmallRows("DB10", T0);
}

// D3 / F11: one year removed; the other stays frozen and readable, across a restart too, and the removed year starts over with no map.
TEST_F(XStoreFrozenRestartTest, RemovingOneYearKeepsTheOtherYearsFrozen) {
    MakeSmallDb("TWOYEARS", {T0, NEXT_YEAR_TS});
    ASSERT_GE(store->FreezeDatabase("TWOYEARS", 0, false, 0).blockschanged(), 2u);
    const fs::path dir = DbDir("TWOYEARS");
    ASSERT_TRUE(fs::exists(dir / "2021.frz"));
    ASSERT_TRUE(fs::exists(dir / "2021.fjr"));
    WriteFileBytes(dir / "2021.frz.tmp", "left by an interrupted save");
    (void)RemoveFiles("TWOYEARS", {"2021.XSTORE"});
    EXPECT_FALSE(fs::exists(dir / "2021.frz"));
    EXPECT_FALSE(fs::exists(dir / "2021.fjr"));
    EXPECT_FALSE(fs::exists(dir / "2021.frz.tmp"));
    EXPECT_TRUE(fs::exists(dir / "frozen.marker"));
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFileOf("TWOYEARS", 2021)), nullptr);
    EXPECT_GT(FrozenBlocksOf(YearFileOf("TWOYEARS", 2020)), 0u);
    Insert("TWOYEARS", NEXT_YEAR_TS + 1, 9.0);
    EXPECT_EQ(FrozenBlocksOf(YearFileOf("TWOYEARS", 2021)), 0u);
    RestartStore();
    ExpectSmallRows("TWOYEARS", T0);
    EXPECT_GT(FrozenBlocksOf(YearFileOf("TWOYEARS", 2020)), 0u);
    EXPECT_EQ(Value("TWOYEARS", NEXT_YEAR_TS + 1), 9.0);
    EXPECT_EQ(Value("TWOYEARS", NEXT_YEAR_TS), -1000.0);
}

// Removing a freeze file on its own would lose rows (the .fjr of an interrupted operation, or the .frz and marker that say which bytes are images).
TEST_F(XStoreFrozenRestartTest, RemoveDBFilesRefusesFreezeFilesOnTheirOwn) {
    FreezeFrozenDb();
    WriteFileBytes(FrozenDbFile("2020.frz.tmp"), "x");
    const XStore_Proto::RemoveDBFiles_REP rep = RemoveFiles("FROZENDB", {"2020.frz", "2020.fjr", "2020.frz.tmp", "frozen.marker"});
    ASSERT_EQ(rep.removestatus_size(), 4);
    for (const std::string &status : rep.removestatus()) EXPECT_NE(status.find("[WARNING]"), std::string::npos) << status;
    for (const char *name : {"2020.frz", "2020.fjr", "2020.frz.tmp", "frozen.marker"}) EXPECT_TRUE(fs::exists(FrozenDbFile(name))) << name;
}

TEST_F(XStoreFrozenRestartTest, TheFreezeCommandRefusesWhatIsBeingRemoved) {
    for (const std::string &scope : {BasePath("FROZENDB") + "/", BasePath("FROZENDB") + "/2020"}) {
        const bool cancelled = XStore::StopBackgroundWorkForTests(scope);
        const XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, false, 0);
        XStore::ResumeBackgroundWorkForTests(scope, cancelled);
        EXPECT_EQ(rep.blockschanged(), 0u) << scope;
        EXPECT_NE(rep.status().find("[WARNING]"), std::string::npos) << rep.status();
        EXPECT_FALSE(fs::exists(FrozenDbFile("2020.fjr"))) << scope;
    }
    FreezeFrozenDb();   // and works again afterwards
}

// A removal that arrives while a block is being frozen waits for that block: it neither pulls the files from under the operation (which would
// fail-stop it and poison the checkpointer) nor leaves its files behind.
TEST_F(XStoreFrozenRestartTest, ARemovalWaitsForTheBlockBeingFrozen) {
    std::atomic<bool> removed{false};
    std::thread remover;
    xstore::frozen::SetStepHookForTests([&](xstore::frozen::Step step) {
        if (step != xstore::frozen::Step::kJournalWritten || remover.joinable()) return;
        remover = std::thread([&] {
            XStore other;
            (void)other.RemoveDB("FROZENDB");
            removed.store(true);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        EXPECT_FALSE(removed.load());
        EXPECT_TRUE(fs::exists(YearFile("FROZENDB")));
    });
    const XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, false, 0);
    ASSERT_TRUE(remover.joinable());
    remover.join();
    xstore::frozen::SetStepHookForTests({});
    EXPECT_NE(rep.status().find("[WARNING]"), std::string::npos) << rep.status();
    EXPECT_EQ(rep.blocksfailed(), 0u) << rep.status();
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_FALSE(fs::exists(DbDir("FROZENDB")));
    EXPECT_FALSE(FreezeRegistry::Any());
}

// ---- removal against running requests ----

// Sequential scan in chunks of one zone-map block, so the fixture's rows take three chunks.
void ScanInChunks() {
    xstore::scanlock::Config config;
    config.chunk_bytes = 1;
    config.parallel_threads = 1;
    xstore::scanlock::Set(config);
}

class XStoreFrozenRemovalTest : public XStoreFrozenRestartTest {
protected:
    std::thread remover;
    std::atomic<bool> removed{false};

    void TearDown() override {
        xstore::scanlock::SetChunkHookForTests(nullptr);
        if (remover.joinable()) remover.join();
        XStoreFrozenRestartTest::TearDown();
    }
    void StartRemovingFrozenDb() {
        remover = std::thread([this] {
            XStore other;
            (void)other.RemoveDB("FROZENDB");
            removed.store(true);
        });
    }
    // Waits until `done` or the deadline.
    template <class Done>
    static void WaitFor(Done done, std::chrono::milliseconds limit) {
        const auto deadline = std::chrono::steady_clock::now() + limit;
        while (!done() && std::chrono::steady_clock::now() < deadline) std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
};

// A chunked scan that spans a removal keeps reading its (unlinked) mapping: the removal must not forget which of those bytes are images before the
// scan has let go, also when the mapping was pushed out of the cache meanwhile.
class XStoreFrozenScanRemovalTest : public XStoreFrozenRemovalTest, public ::testing::WithParamInterface<bool> {};

TEST_P(XStoreFrozenScanRemovalTest, AScanThatSpansARemovalReturnsOnlyRowsThatWereInserted) {
    const bool evicted = GetParam();
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || remover.joinable()) return;
        if (evicted) {   // far more files than the cache holds
            for (int i = 0; i < 3000; ++i) store->MapFileForTests((fs::current_path() / ("filler_" + std::to_string(i))).string(), ROW_LENGTH, 1);
        }
        StartRemovingFrozenDb();
        WaitFor([&] { return !fs::exists(YearFile("FROZENDB")); }, std::chrono::seconds(5));
        WaitFor([&] { return removed.load(); }, std::chrono::milliseconds(500));
        EXPECT_FALSE(removed.load()) << "the removal finished under the scan";
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    ASSERT_TRUE(remover.joinable());
    remover.join();
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_TRUE(removed.load());
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFile("FROZENDB")), nullptr) << "forgotten once the scan let go";
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
}
INSTANTIATE_TEST_SUITE_P(Mapping, XStoreFrozenScanRemovalTest, ::testing::Bool());

// A scan that outlasts the removal's bounded wait: the maps stay, so it still reads rows, and the year cannot be created again under it until a
// restart.
TEST_F(XStoreFrozenRemovalTest, AScanThatOutlastsTheRemovalWaitKeepsTheMaps) {
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || remover.joinable()) return;
        StartRemovingFrozenDb();
        WaitFor([&] { return removed.load(); }, std::chrono::milliseconds(XStoreTunables::BACKGROUND_REMOVE_WAIT_MS + 10000));
        EXPECT_TRUE(removed.load()) << "the removal gives up waiting";
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    remover.join();
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_GT(FrozenBlocksOf(YearFile("FROZENDB")), 0u) << "the map is kept";
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    CreateTestDb(*store, "FROZENDB", XStore_Proto::SECOND, ROW_LENGTH);
    ExpectUnaryInsertsBlocked(T0 + 5000);
    // A request spanning the blocked year and the next one: refused for the first, the second's row goes in.
    for (const auto mode : {XStore_Proto::SYNC, XStore_Proto::ASYNC, XStore_Proto::BYPASS}) {
        XStore_Proto::RangeInsert_REQ req;
        req.set_dbname("FROZENDB");
        req.set_durabilitymode(mode);
        for (const unsigned long long ts : {T0 + 5001, NEXT_YEAR_TS + static_cast<unsigned long long>(mode)}) {
            XStore_Proto::RangeInsert_DATA *entry = req.add_rangeinsert_data();
            entry->set_timestamp(ts);
            *entry->mutable_data() = MakeRow({FDouble(4.0), FUInt64(1), FBytes("small")});
        }
        XStore_Proto::RangeInsert_REP rep;
        store->RangeInsert(&req, &rep);
        EXPECT_NE(rep.insertstatus().find("[ERROR]"), std::string::npos) << rep.insertstatus();
        EXPECT_NE(rep.insertstatus().find(std::string("2020.XSTORE is ") + XStore::kYearBlockedText), std::string::npos) << rep.insertstatus();
        EXPECT_EQ(rep.insertstatus().find("2021.XSTORE"), std::string::npos) << rep.insertstatus();
        const unsigned long long next = NEXT_YEAR_TS + static_cast<unsigned long long>(mode);
        WaitFor([&] { return Value("FROZENDB", next) == 4.0; }, std::chrono::seconds(5));
        EXPECT_EQ(Value("FROZENDB", next), 4.0) << mode;
    }
    XStore_Proto::UnaryInsert_REP other_year;
    store->UnaryInsert(NEXT_YEAR_TS + 100, MakeRow({FDouble(6.0), FUInt64(1), FBytes("small")}), "FROZENDB", &other_year, XStore_Proto::ASYNC);
    EXPECT_NE(other_year.insertstatus().find("[INFO]"), std::string::npos) << other_year.insertstatus();
    WaitFor([&] { return Value("FROZENDB", NEXT_YEAR_TS + 100) == 6.0; }, std::chrono::seconds(5));
    EXPECT_EQ(Value("FROZENDB", NEXT_YEAR_TS + 100), 6.0);
    EXPECT_FALSE(fs::exists(YearFile("FROZENDB")));
    CrashAndRestartStore();
    ASSERT_NE(SyncInsert(5000, 3.0).find("[INFO]"), std::string::npos);
    EXPECT_EQ(FirstColumn(5000), 3.0);
}

// The first removal gave up on a scan. Later ones find nothing held (the first dropped the fds and mappings from the caches), and must not forget the
// maps all the same.
TEST_F(XStoreFrozenRemovalTest, ADuplicateFileNameDoesNotForgetAMapAScanStillNeeds) {
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || remover.joinable()) return;
        remover = std::thread([this] {
            (void)RemoveFiles("FROZENDB", {"2020.XSTORE", "2020.XSTORE"});
            removed.store(true);
        });
        WaitFor([&] { return removed.load(); }, std::chrono::milliseconds(XStoreTunables::BACKGROUND_REMOVE_WAIT_MS + 10000));
        EXPECT_TRUE(removed.load()) << "the removal gives up waiting";
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    ASSERT_TRUE(remover.joinable());
    remover.join();
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_GT(FrozenBlocksOf(YearFile("FROZENDB")), 0u) << "the map is kept";
    ExpectUnaryInsertsBlocked(T0 + 5000);
}

TEST_F(XStoreFrozenRemovalTest, ASecondRemovalAfterARecreateKeepsTheMapOfATimedOutOne) {
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || remover.joinable()) return;
        StartRemovingFrozenDb();
        WaitFor([&] { return removed.load(); }, std::chrono::milliseconds(XStoreTunables::BACKGROUND_REMOVE_WAIT_MS + 10000));
        ASSERT_TRUE(removed.load()) << "the removal gives up waiting";
        CreateTestDb(*store, "FROZENDB", XStore_Proto::SECOND, ROW_LENGTH);
        (void)store->RemoveDB("FROZENDB");
        EXPECT_FALSE(fs::exists(DbDir("FROZENDB")));
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    ASSERT_TRUE(remover.joinable());
    remover.join();
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_GT(FrozenBlocksOf(YearFile("FROZENDB")), 0u) << "the map is kept";
}

// A removal that fails (a directory it cannot empty) after giving up on a scan keeps the maps for good too: its retry finds nothing held.
TEST_F(XStoreFrozenRemovalTest, AFailedRemovalThatOutlastsTheWaitKeepsTheMapsThroughItsRetry) {
    if (geteuid() == 0) GTEST_SKIP() << "root removes files from a read-only directory";
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    const fs::path stuck = DbDir("FROZENDB") / "stuck";
    ASSERT_TRUE(fs::create_directory(stuck));
    WriteFileBytes(stuck / "x", "x");
    struct Writable {
        fs::path dir;
        void Now() const {
            std::error_code ec;
            fs::permissions(dir, fs::perms::owner_all, ec);
        }
        ~Writable() { Now(); }
    } writable{stuck};
    fs::permissions(stuck, fs::perms::owner_read | fs::perms::owner_exec);
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || remover.joinable()) return;
        StartRemovingFrozenDb();
        WaitFor([&] { return removed.load(); }, std::chrono::milliseconds(XStoreTunables::BACKGROUND_REMOVE_WAIT_MS + 10000));
        ASSERT_TRUE(removed.load()) << "the removal gives up waiting";
        EXPECT_TRUE(fs::exists(stuck / "x")) << "the first removal was meant to fail";
        writable.Now();
        (void)store->RemoveDB("FROZENDB");
        EXPECT_FALSE(fs::exists(DbDir("FROZENDB")));
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    ASSERT_TRUE(remover.joinable());
    remover.join();
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_GT(FrozenBlocksOf(YearFile("FROZENDB")), 0u) << "the map is kept";
}

// Two removals of one year side by side: the second finds nothing held (the first has the mapping), so it must not run until the first is done.
TEST_F(XStoreFrozenRemovalTest, ASecondRemovalOfAYearWaitsForTheFirst) {
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    std::thread second;
    std::atomic<bool> second_done{false};
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || remover.joinable()) return;
        remover = std::thread([this] {
            (void)RemoveFiles("FROZENDB", {"2020.XSTORE"});
            removed.store(true);
        });
        WaitFor([&] { return !fs::exists(YearFile("FROZENDB")); }, std::chrono::seconds(5));
        second = std::thread([&] {
            (void)RemoveFiles("FROZENDB", {"2020.XSTORE"});
            second_done.store(true);
        });
        WaitFor([&] { return second_done.load(); }, std::chrono::seconds(1));
        EXPECT_FALSE(second_done.load()) << "the second removal ran beside the first";
        EXPECT_FALSE(removed.load()) << "the first removal finished under the scan";
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    if (second.joinable()) second.join();
    ASSERT_TRUE(remover.joinable());
    remover.join();
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_TRUE(second_done.load());
    EXPECT_EQ(FreezeRegistry::Instance().Find(YearFile("FROZENDB")), nullptr) << "forgotten once the scan let go";
}

// A removal that throws once its files are gone and the caches have forgotten them (an allocation that fails): the maps stay all the same, for the
// scan that still reads the old mapping and against inserts into the year.
class XStoreFrozenThrowingRemovalTest : public XStoreFrozenRemovalTest, public ::testing::WithParamInterface<bool> {};

TEST_P(XStoreFrozenThrowingRemovalTest, KeepsTheMapsThroughARetryUnderAScan) {
    const bool whole_db = GetParam();
    FreezeFrozenDb();
    ScanInChunks();
    const std::string expected = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "RAWDB").SerializeAsString();
    const auto remove = [&] {
        if (whole_db) (void)store->RemoveDB("FROZENDB");
        else (void)RemoveFiles("FROZENDB", {"2020.XSTORE"});
    };
    bool ran = false;
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk) {
        if (chunk != 0 || ran) return;
        ran = true;
        xstore::frozen::SetStepHookForTests([](xstore::frozen::Step step) {
            if (step == xstore::frozen::Step::kRemovalUnlinked) throw std::bad_alloc();
        });
        EXPECT_THROW(remove(), std::bad_alloc);
        xstore::frozen::SetStepHookForTests({});
        EXPECT_FALSE(fs::exists(YearFile("FROZENDB")));
        // The retry finds nothing held. For a whole database it needs the database back, which also shows the year refusing inserts.
        if (whole_db) {
            CreateTestDb(*store, "FROZENDB", XStore_Proto::SECOND, ROW_LENGTH);
            ExpectUnaryInsertsBlocked(T0 + 5000);
        }
        remove();
        if (whole_db) CreateTestDb(*store, "FROZENDB", XStore_Proto::SECOND, ROW_LENGTH);
        ExpectUnaryInsertsBlocked(T0 + 5000);
    });
    const std::string reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB").SerializeAsString();
    xstore::scanlock::SetChunkHookForTests(nullptr);
    ASSERT_TRUE(ran);
    EXPECT_TRUE(reply == expected) << "rows that were never inserted";
    EXPECT_GT(FrozenBlocksOf(YearFile("FROZENDB")), 0u) << "the map is kept";
}
INSTANTIATE_TEST_SUITE_P(Removal, XStoreFrozenThrowingRemovalTest, ::testing::Bool(),
                         [](const ::testing::TestParamInfo<bool> &info) { return info.param ? "RemoveDB" : "RemoveDBFiles"; });

// A removal that arrives while a writer thaws a block of the database waits for the thaw instead of pulling the directory from under it.
TEST_F(XStoreFrozenRemovalTest, ARemovalWaitsForAWritersThaw) {
    FreezeFrozenDb();
    xstore::frozen::SetStepHookForTests([&](xstore::frozen::Step step) {
        if (step != xstore::frozen::Step::kJournalWritten || remover.joinable()) return;
        StartRemovingFrozenDb();
        WaitFor([&] { return !fs::exists(DbDir("FROZENDB")); }, std::chrono::milliseconds(1500));
        EXPECT_TRUE(fs::exists(YearFile("FROZENDB"))) << "removed under the thaw";
    });
    (void)SyncInsert(5000, -1.0);
    ASSERT_TRUE(remover.joinable());
    remover.join();
    xstore::frozen::SetStepHookForTests({});
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_FALSE(fs::exists(DbDir("FROZENDB")));
    EXPECT_FALSE(FreezeRegistry::Any());
}

// ---- a removed year whose freeze files could not all be deleted ----

class XStoreFrozenFailedRemovalTest : public XStoreFrozenRestartTest {
protected:
    // Removes 2020 of FROZENDB with the unlink of one freeze file failing, then: no insert can create the year again in this process, and after a
    // restart the year starts empty.
    void RemoveWithAFailingUnlinkThenRecreate(xstore::frozen::FaultPoint point, const char *left_behind) {
        xstore::frozen::SetFaultHookForTests([point](xstore::frozen::FaultPoint p) { return p == point; });
        const XStore_Proto::RemoveDBFiles_REP rep = RemoveFiles("FROZENDB", {"2020.XSTORE"});
        xstore::frozen::SetFaultHookForTests({});
        bool reported = false;
        for (const std::string &status : rep.removestatus()) reported = reported || status.find("[ERROR]") != std::string::npos;
        EXPECT_TRUE(reported);
        ASSERT_TRUE(fs::exists(FrozenDbFile(left_behind)));
        if (std::string(left_behind) == "2020.fjr") {
            EXPECT_EQ(fs::file_size(FrozenDbFile(left_behind)), 0u) << "cleared before the unlink";
        }
        EXPECT_NE(SyncInsert(7, -7.0).find("[ERROR]"), std::string::npos);
        EXPECT_FALSE(fs::exists(YearFile("FROZENDB"))) << "the year must not come back next to the old freeze files";
        for (int restart = 0; restart < 2; ++restart) {
            CrashAndRestartStore();
            EXPECT_FALSE(fs::exists(FrozenDbFile("2020.frz")));
            ASSERT_NE(SyncInsert(8, -8.0).find("[INFO]"), std::string::npos);
            EXPECT_EQ(Value("FROZENDB", T0 + 8), -8.0);
            EXPECT_EQ(Value("FROZENDB", T0 + 9), -1000.0) << "an old row came back";
            EXPECT_EQ(Value("FROZENDB", T0 + 30000), -1000.0) << "an old row came back";
        }
    }
};

TEST_F(XStoreFrozenFailedRemovalTest, AJournalThatCannotBeDeletedNeverReachesARecreatedYear) {
    CrashAFreeze();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    RemoveWithAFailingUnlinkThenRecreate(xstore::frozen::FaultPoint::kJournalRemove, "2020.fjr");
}

TEST_F(XStoreFrozenFailedRemovalTest, AFreezeMapThatCannotBeDeletedNeverReachesARecreatedYear) {
    FreezeFrozenDb();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    RemoveWithAFailingUnlinkThenRecreate(xstore::frozen::FaultPoint::kFrzRemove, "2020.frz");
}

TEST_F(XStoreFrozenFailedRemovalTest, ARepeatedRemovalDoesNotLiftTheRefusalOfAFailedOne) {
    FreezeFrozenDb();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint p) { return p == xstore::frozen::FaultPoint::kFrzRemove; });
    (void)RemoveFiles("FROZENDB", {"2020.XSTORE"});
    xstore::frozen::SetFaultHookForTests({});
    ASSERT_TRUE(fs::exists(FrozenDbFile("2020.frz")));
    (void)RemoveFiles("FROZENDB", {"2020.XSTORE"});   // the freeze files can be deleted now
    EXPECT_FALSE(fs::exists(FrozenDbFile("2020.frz")));
    ExpectUnaryInsertsBlocked(T0 + 7);
    (void)store->RemoveDB("FROZENDB");
    CreateTestDb(*store, "FROZENDB", XStore_Proto::SECOND, ROW_LENGTH);
    ExpectUnaryInsertsBlocked(T0 + 7);
}

// A .CFG that cannot be deleted ends the removal before anything is retired: the database stays whole, and its frozen blocks stay writable.
TEST_F(XStoreFrozenRestartTest, ARemovalThatCannotDeleteTheCfgRemovesNothing) {
    if (geteuid() == 0) GTEST_SKIP() << "root removes files from a read-only directory";
    FreezeFrozenDb();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    {
        struct Writable {
            fs::path dir;
            ~Writable() {
                std::error_code ec;
                fs::permissions(dir, fs::perms::owner_all, ec);
            }
        } writable{DbDir("FROZENDB")};
        fs::permissions(writable.dir, fs::perms::owner_read | fs::perms::owner_exec);
        const XStore_Proto::RemoveDB_REP rep = store->RemoveDB("FROZENDB");
        EXPECT_NE(rep.removestatus().find("[ERROR]"), std::string::npos) << rep.removestatus();
        EXPECT_NE(rep.removestatus().find("FROZENDB.CFG"), std::string::npos) << rep.removestatus();
        EXPECT_EQ(rep.removestatus().find(store->data_store_dir), std::string::npos) << rep.removestatus();
    }
    EXPECT_TRUE(fs::exists(CfgFile()));
    const auto map = MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map);
    EXPECT_FALSE(map->retired());
    ExpectAllProbesEqual();
    const std::string inserted = SyncInsert(5000, -1.0);   // into a frozen block: thawed first
    ASSERT_NE(inserted.find("[INFO]"), std::string::npos) << inserted;
    EXPECT_EQ(FirstColumn(5000), -1.0);
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    const XStore_Proto::RemoveDB_REP again = store->RemoveDB("FROZENDB");
    EXPECT_NE(again.removestatus().find("[INFO]"), std::string::npos) << again.removestatus();
    EXPECT_FALSE(fs::exists(DbDir("FROZENDB")));
}

// ---- database names ----

// A name that is another spelling of a database's path would miss every freeze map and range lock keyed by the canonical one.
TEST_F(XStoreFrozenRestartTest, AnAliasOfADatabaseNameReadsAndWritesNothing) {
    FreezeFrozenDb();
    const std::string before = ReadFileBytes(FrozenDbFile("2020.frz"));
    for (const std::string &alias : {std::string("./frozendb"), std::string("FROZENDB/"), std::string("FROZENDB/."),
                                     std::string("FROZENDB\0X", 10)}) {
        SCOPED_TRACE(alias);
        const XStore_Proto::RangeQuery_REP range = RangeQuery(*store, T0, T0 + 99, alias);
        EXPECT_EQ(range.queryresponse_size(), 0) << range.querystatus();
        EXPECT_NE(range.querystatus().find("does not exist"), std::string::npos) << range.querystatus();
        EXPECT_EQ(Value(alias, T0 + 1), -1000.0);
        EXPECT_EQ(SyncInsert(1, -1.0, alias).find("[INFO]"), std::string::npos);
        const XStore_Proto::Freeze_REP freeze = store->FreezeDatabase(alias, 0, /*thaw=*/true, 0);
        EXPECT_EQ(freeze.blockschanged(), 0u) << freeze.status();
    }
    EXPECT_TRUE(ReadFileBytes(FrozenDbFile("2020.frz")) == before);
    ExpectAllProbesEqual();
}

TEST(XStoreDbNameTest, OnlyOnePathComponentOtherThanTheWalDirectoryIsADbName) {
    for (const std::string &name : {std::string(), std::string("."), std::string(".."), std::string("A/B"), std::string("/A"), std::string("A/"),
                                    std::string("A\0B", 3), std::string("WAL")}) {
        EXPECT_FALSE(XStore::ValidDbName(name)) << name;
    }
    for (const char *name : {"A", "...", ".A", "A.B", "A..", "LIVE_X_HOST.DOMAIN_7", "WAL2", "A B"}) EXPECT_TRUE(XStore::ValidDbName(name)) << name;
    EXPECT_TRUE(XStore::ValidPathComponent("WAL"));
}

// A removal given a name that is not a database's removes nothing: "" would be the data store itself, ".." the directory above it, "wal" the log.
// The names below never reach outside this test's scratch directory, whatever the removal does with them.
TEST_F(XStoreFrozenRestartTest, ARemovalOfANameThatIsNotADatabaseRemovesNothing) {
    const fs::path store_dir = store->data_store_dir;
    ASSERT_EQ(store_dir.parent_path(), fs::current_path());
    ASSERT_NE(fs::current_path().filename().string().find("xstore_frozen"), std::string::npos);
    WriteFileBytes(fs::current_path() / "sentinel", "keep");
    const auto expect_intact = [&] {
        EXPECT_TRUE(fs::exists(fs::current_path() / "sentinel"));
        EXPECT_TRUE(fs::exists(store_dir / "WAL"));
        EXPECT_TRUE(fs::exists(CfgFile()));
        EXPECT_TRUE(fs::exists(YearFile("FROZENDB")));
        EXPECT_TRUE(fs::exists(YearFile("RAWDB")));
    };
    for (const std::string &name : {std::string(), std::string("."), std::string(".."), std::string("./frozendb"), std::string("frozendb/"),
                                    std::string("FROZENDB\0X", 10), std::string("wal")}) {
        SCOPED_TRACE(name);
        std::string upper = name;
        for (char &c : upper) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        ASSERT_FALSE(XStore::ValidDbName(upper)) << "not going to hand this name to a removal";
        EXPECT_NE(store->RemoveDB(name).removestatus().find("[WARNING]"), std::string::npos);
        expect_intact();
        XStore_Proto::RemoveDBFiles_REQ req;
        req.set_dbname(name);
        for (const char *file : {"2020.XSTORE", "shard_0.WAL", "sentinel"}) req.add_filename(file);
        const XStore_Proto::RemoveDBFiles_REP refused = store->RemoveDBFiles(&req, name);
        EXPECT_EQ(refused.removestatus_size(), 3);
        for (const std::string &status : refused.removestatus()) EXPECT_NE(status.find("[WARNING]"), std::string::npos) << status;
        expect_intact();
        EXPECT_NE(store->CreateDB(name, XStore_Proto::SECOND, ROW_LENGTH, 0, {}, {}).createdbstatus().find("[WARNING]"), std::string::npos);
        expect_intact();
    }
    // File names: one component each, and no NUL, which would cut the name after the checks that look at its end.
    XStore_Proto::RemoveDBFiles_REQ req;
    req.set_dbname("FROZENDB");
    for (const std::string &file : {std::string(), std::string("."), std::string(".."), std::string("FROZENDB.CFG\0x", 14),
                                    std::string("2020.XSTORE\0.txt", 16)}) {
        req.add_filename(file);
    }
    const XStore_Proto::RemoveDBFiles_REP rep = store->RemoveDBFiles(&req, "FROZENDB");
    ASSERT_EQ(rep.removestatus_size(), 5);
    for (const std::string &status : rep.removestatus()) EXPECT_NE(status.find("[WARNING]"), std::string::npos) << status;
    expect_intact();
}

// A start-up whose recovery threw is run again by the next XStore of the directory.
TEST(XStoreStartupTest, AFailedStartUpRunsItsRecoveryAgain) {
    if (geteuid() == 0) GTEST_SKIP() << "root lists every directory";
    for (auto &shard : XStore::cfg_shards) shard.map.clear();
    FreezeRegistry::Instance().Clear();
    xstore_test::ScratchDir scratch("xstore_frozen_startup");
    const fs::path db = fs::current_path() / "DataStore" / "ORPHANDB";
    fs::create_directories(db);
    std::ofstream(db / "2020.fjr") << "orphan";
    fs::permissions(db, fs::perms::owner_write | fs::perms::owner_exec);   // searchable, not listable
    EXPECT_THROW(XStore first, std::runtime_error);
    fs::permissions(db, fs::perms::owner_all);
    ASSERT_TRUE(fs::exists(db / "2020.fjr"));
    XStore second;
    EXPECT_FALSE(fs::exists(db / "2020.fjr")) << "the second construction did not run the recovery";
    walring::Checkpointer::Instance().ClearPoisonForTests();
}

}  // namespace

TEST_F(XStoreFrozenRestartTest, TheEncodingRecordsOfADatabaseAreKeptBetweenFreezeCalls) {
    MakeSmallDb("HINTDB", {T0, NEXT_YEAR_TS});
    ASSERT_EQ(store->FreezeDatabase("HINTDB", 0, false, 1).blockschanged(), 1u);
    const uint32_t after_first = xstore::frozen::BlocksRememberedForTests("HINTDB");
    ASSERT_GT(after_first, 0u);
    ASSERT_EQ(store->FreezeDatabase("HINTDB", 0, false, 0).blockschanged(), 1u);
    EXPECT_GT(xstore::frozen::BlocksRememberedForTests("HINTDB"), after_first) << "the second call started over";
    ExpectSmallRows("HINTDB", T0);
    ExpectSmallRows("HINTDB", NEXT_YEAR_TS);
}

TEST_F(XStoreFrozenRestartTest, AFreezeCallThatStopsEarlyStillWritesTheFrz) {
    MakeSmallDb("PARTDB", {T0, NEXT_YEAR_TS});
    ASSERT_EQ(store->FreezeDatabase("PARTDB", 0, false, 1).blockschanged(), 1u);
    EXPECT_TRUE(fs::exists(BasePath("PARTDB") + "/2020.frz"));
}
