// Freeze, thaw and crash recovery on a plain file (no XStore): the file holds rows of a typed-looking layout; every operation is checked against a
// snapshot of the raw rows, and every step of the protocol is "crashed" in turn (a hook throws after the step) and recovered. The D1 tests (plan
// amendments) inject I/O errors instead: an operation that fails after its journal record is durable either undoes itself or fails the file.
#include <gtest/gtest.h>

#include <fcntl.h>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <new>
#include <numeric>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "include/XStore/XStore_Crc32c.h"
#include "include/XStore/XStore_FreezeMap.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_ScanLock.h"
#include "include/XStore/XStore_Tunables.h"
#include "include/XStore/XStore_WalCheckpoint.h"
#include "XStoreFrozenTestSupport.h"
#include "XStoreTestSupport.h"

namespace {
using namespace xstore::frozen;
namespace fs = std::filesystem;

constexpr uint16_t ROW_LENGTH = 1408;
// Blocks are named relative to a zone-map block so the tests hold for any part count: ZONE1 is the first freeze block of zone-map block 1.
constexpr uint64_t ZONE1 = Geometry::PARTS;
using Blocks = std::initializer_list<uint64_t>;

struct CrashInjected {};

constexpr auto NotRemoved = [] { return false; };   // LockThawed*'s removed() for a writer whose database stays

class FrozenFileTest : public ::testing::Test {
protected:
    void SetUp() override {
        methods = xstore_frozen_test::MethodsFromEnvironment();
        ASSERT_NE(methods, 0) << xstore_frozen_test::BAD_METHOD_MESSAGE;
        walring::Checkpointer::Instance().ClearPoisonForTests();
        scratch = std::make_unique<xstore_test::ScratchDir>("xstore_frozenfile");
        path = (fs::current_path() / "DataStore" / "2023.XSTORE").string();
        FreezeRegistry::Instance().Clear();
        rows = Geometry::For(ROW_LENGTH).rows_per_zone_block * 3;
        // Compressible rows in [0, filled); the rest stays holes (sparse). `filled` ends 300 rows short of two zone-map blocks, so one freeze
        // block holds live rows followed by holes.
        filled = rows * 2 / 3 - 300;
        fd = open(path.c_str(), O_RDWR | O_CREAT, 0644);
        ASSERT_GE(fd, 0);
        ASSERT_EQ(ftruncate(fd, static_cast<off_t>(rows * ROW_LENGTH)), 0);
        std::mt19937 gen(3);
        for (uint64_t r = 0; r < filled; ++r) {
            std::string row(ROW_LENGTH, '\0');
            row[0] = 1;
            for (size_t c = 8; c + 8 <= row.size(); c += 8) row[c] = static_cast<char>(gen() % 4);
            ASSERT_EQ(pwrite(fd, row.data(), row.size(), static_cast<off_t>(r * ROW_LENGTH)), static_cast<ssize_t>(row.size()));
        }
        ASSERT_EQ(fdatasync(fd), 0);
        snapshot = ReadAll();
        map = FreezeRegistry::Instance().GetOrCreate(path, ROW_LENGTH, rows);
    }
    void TearDown() override {
        SetStepHookForTests({});
        SetFaultHookForTests({});
        SetDecoderAllocationFailsForTests(false);
        xstore::scanlock::SetChunkHookForTests(nullptr);   // a failed ASSERT must not leak a scan setting into later tests
        xstore::scanlock::Set(xstore::scanlock::Config{});
        if (fd >= 0) close(fd);
        fd = -1;
        FreezeRegistry::Instance().Clear();
        walring::Checkpointer::Instance().ClearPoisonForTests();
    }
    // Hides xstore::frozen::FreezeBlock in the tests: a call without options freezes with XSTORE_TEST_FREEZE_METHOD. The column method gets
    // every 8-byte word after the first as a cell (the rows written here vary in the first byte of such words).
    FreezeResult FreezeBlock(int file, FreezeMap &target, uint64_t block) const {
        ColumnLayout columns;
        for (uint16_t at = 8; at + 8 <= target.geometry().row_length; at += 8) columns.typed.push_back({at, 8, false});
        Options options;
        options.methods = methods;
        if (methods == MethodBit(Method::kColumns)) options.columns = &columns;
        return FreezeBlock(file, target, block, options);
    }
    // Like a Freeze call of one block: the .frz the freeze removed is written back (xstore::frozen::FreezeBlock alone leaves it removed).
    FreezeResult FreezeBlock(int file, FreezeMap &target, uint64_t block, const Options &options) const {
        const FreezeResult result = xstore::frozen::FreezeBlock(file, target, block, options);
        SaveAfterRun(target);
        return result;
    }
    std::vector<FreezeItem> FreezeBatch(std::initializer_list<uint64_t> blocks) const {
        ColumnLayout columns;
        for (uint16_t at = 8; at + 8 <= map->geometry().row_length; at += 8) columns.typed.push_back({at, 8, false});
        Options options;
        options.methods = methods;
        if (methods == MethodBit(Method::kColumns)) options.columns = &columns;
        std::vector<FreezeItem> items;
        for (const uint64_t block : blocks) items.push_back({.block = block});
        xstore::frozen::FreezeBlocks(fd, *map, items, options);
        return items;
    }
    static void ExpectResults(const std::vector<FreezeItem> &items, std::initializer_list<FreezeResult> want) {
        std::vector<FreezeResult> got;
        for (const FreezeItem &item : items) got.push_back(item.result);
        EXPECT_EQ(got, std::vector<FreezeResult>(want));
    }
    // A brand-new file, map and scratch directory (the crash tests run several scenarios in one test body). The old ScratchDir must be gone BEFORE
    // the new one is made: its destructor restores the working directory it saw at construction.
    void FreshFile() {
        TearDown();
        scratch.reset();
        SetUp();
    }

    // A compressible live row (marker 1) at `row` of a file of `row_length`-byte rows.
    static void WriteLiveRow(int file, uint16_t row_length, uint64_t row) {
        std::string bytes(row_length, '\0');
        bytes[0] = 1;
        for (size_t c = 8; c + 8 <= bytes.size(); c += 64) bytes[c] = static_cast<char>((row * 7 + c) % 5);
        ASSERT_EQ(pwrite(file, bytes.data(), bytes.size(), static_cast<off_t>(row * row_length)), static_cast<ssize_t>(bytes.size()));
    }
    std::string ReadAll() {
        std::string all(rows * ROW_LENGTH, '\0');
        size_t done = 0;
        while (done < all.size()) {
            const ssize_t n = pread(fd, all.data() + done, all.size() - done, static_cast<off_t>(done));
            if (n <= 0) break;
            done += static_cast<size_t>(n);
        }
        return all;
    }
    // Every row of the file as the raw layout would hold it, through the frozen-aware reader.
    std::string ReadAllRaw() {
        std::string all(rows * ROW_LENGTH, '\0');
        const auto current = FreezeRegistry::Instance().Find(path);
        for (uint64_t b = 0; b < Geometry::For(ROW_LENGTH).BlockCountForRows(rows); ++b) {
            const Geometry g = Geometry::For(ROW_LENGTH);
            if (g.RowCount(b) == 0) continue;
            if (current && current->IsFrozen(b)) {
                std::string raw;
                EXPECT_TRUE(ReadBlockRaw(fd, *current, b, raw)) << "block " << b;
                if (raw.size() == g.ByteLength(b)) std::copy(raw.begin(), raw.end(), all.begin() + static_cast<std::ptrdiff_t>(g.ByteOffset(b)));
            } else {
                EXPECT_EQ(pread(fd, all.data() + g.ByteOffset(b), g.ByteLength(b), static_cast<off_t>(g.ByteOffset(b))), static_cast<ssize_t>(g.ByteLength(b)));
            }
        }
        return all;
    }
    // "Restart": forget every in-memory map (and the poisoned checkpointer), reload from the files, redo the journal. As start-up does (Task 7), a
    // missing .frz under frozen.marker means "rebuild from the blocks", not "nothing frozen".
    // map_rows / row_length: the layout the restarted map is made with (0 = the file's own).
    RecoveryResult RestartWithoutCheck(uint64_t map_rows = 0, uint16_t row_length = ROW_LENGTH) {
        FreezeRegistry::Instance().Clear();
        walring::Checkpointer::Instance().ClearPoisonForTests();
        map = FreezeRegistry::Instance().GetOrCreate(path, row_length, map_rows == 0 ? rows : map_rows);
        const bool must_rebuild = !FreezeMap::FrzExists(path) && fs::exists(FreezeMap::MarkerPath(path));
        if (must_rebuild || !map->Load()) {
            EXPECT_TRUE(map->RebuildFromBlocks(fd));
        }
        return RecoverFile(fd, *map);
    }
    void Restart() {
        const RecoveryResult result = RestartWithoutCheck();
        ASSERT_TRUE(result.ok);
        ASSERT_FALSE(map->failed());
    }
    uint64_t DiskBytes() {
        struct stat st {};
        fstat(fd, &st);
        return static_cast<uint64_t>(st.st_blocks) * 512;
    }
    std::string JournalFile() const { return (fs::path(path).parent_path() / "2023.fjr").string(); }
    std::string JournalBytes() const {
        std::ifstream in(JournalFile(), std::ios::binary);
        return std::string(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    void WriteJournalBytes(const std::string &bytes) const {
        std::ofstream out(JournalFile(), std::ios::binary | std::ios::trunc);
        out << bytes;
    }
    // The journal record of a thaw of `block`, left behind by a crash right after it was written: the block is frozen, the thaw "crashes", and the
    // restart redoes it (the block is raw again afterwards).
    std::string CrashedThawRecord(uint64_t block) {
        EXPECT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
        SetStepHookForTests([](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
        EXPECT_THROW((void)ThawBlock(fd, *map, block), CrashInjected);
        SetStepHookForTests({});
        std::string record = JournalBytes();
        Restart();
        return record;
    }
    // The fail-stop state of D1: the file failed, the gate open, the checkpointer poisoned, both operations refused, the journal untouched by them.
    void ExpectFailStopped() {
        EXPECT_TRUE(map->failed());
        EXPECT_TRUE(FreezeRegistry::Any()) << "the failed file counts in the gate, so writers look it up and are refused";
        EXPECT_EQ(MapFor(path), map);
        EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
        const std::string journal = JournalBytes();
        EXPECT_FALSE(journal.empty()) << "the record is kept for the next start";
        EXPECT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kError);
        EXPECT_FALSE(ThawBlock(fd, *map, 1));
        // A writer of any row of the file is refused under its own lock (Task 6), and leaves the lock dropped.
        const uint64_t row_offset = Geometry::For(ROW_LENGTH).ByteOffset(5) + ROW_LENGTH;
        int taken = 0, dropped = 0;
        EXPECT_THROW((void)LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved), std::runtime_error);
        EXPECT_EQ(taken, 1);
        EXPECT_EQ(dropped, 1);
        EXPECT_EQ(JournalBytes(), journal) << "a refused operation does not rewrite the journal";
    }

    std::unique_ptr<xstore_test::ScratchDir> scratch;
    std::string path;
    int fd = -1;
    uint64_t rows = 0;
    uint64_t filled = 0;   // rows [0, filled) hold data, the rest are holes
    std::string snapshot;
    std::shared_ptr<FreezeMap> map;
    uint8_t methods = ALL_METHODS;   // what a FreezeBlock call without options offers
};

TEST(MinSavingPercentTest, ParsesDigitsFrom5To90AndNothingElse) {
    unsigned percent = 7;
    for (const char *good : {"5", "20", "90", "050"}) {
        EXPECT_TRUE(ParseMinSavingPercent(good, percent)) << good;
    }
    ASSERT_TRUE(ParseMinSavingPercent("90", percent));
    EXPECT_EQ(percent, 90u);
    percent = 7;
    for (const char *bad : {"4", "91", "0", "", " 20", "20 ", "+20", "-20", "2e1", "0x14", "20%", "99999999999999999999", "abc"}) {
        EXPECT_FALSE(ParseMinSavingPercent(bad, percent)) << bad;
    }
    EXPECT_FALSE(ParseMinSavingPercent(nullptr, percent));
    EXPECT_EQ(percent, 7u);   // a refusal leaves the output alone
}

TEST_F(FrozenFileTest, AFrozenBlockReadsBackAsTheRawRowsAndTakesLessDisk) {
    const uint64_t before = DiskBytes();
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_EQ(fdatasync(fd), 0);
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot);
    EXPECT_LT(DiskBytes(), before) << "the hole punch gave pages back";
    const Geometry g = Geometry::For(ROW_LENGTH);
    char first;
    ASSERT_EQ(pread(fd, &first, 1, static_cast<off_t>(g.ByteOffset(1))), 1);
    EXPECT_EQ(static_cast<uint8_t>(first), BLOCK_MAGIC);
}

TEST_F(FrozenFileTest, OpenDatabaseDirOpensTheYearsThatHaveFreezeFiles) {
    ASSERT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    FreezeRegistry::Instance().Clear();
    const fs::path dir = fs::path(path).parent_path();
    // Not year files: a stem that would wrap to 2023 as an unsigned short, one with a leading zero, one that is no number.
    for (const char *name : {"67559.fjr", "02023.fjr", "x.frz"}) std::ofstream(dir / name) << "junk";
    std::vector<unsigned short> asked;
    EXPECT_EQ(OpenDatabaseDir(dir.string(), ROW_LENGTH,
                              [&](unsigned short year) {
                                  asked.push_back(year);
                                  return path;
                              }),
              1u);
    EXPECT_EQ(asked, std::vector<unsigned short>{2023});
    map = FreezeRegistry::Instance().Find(path);
    ASSERT_TRUE(map);
    EXPECT_TRUE(map->IsFrozen(0));
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_FALSE(map->failed());
    EXPECT_EQ(ReadAllRaw(), snapshot);
    for (const char *name : {"67559.fjr", "02023.fjr", "x.frz"}) EXPECT_TRUE(fs::exists(dir / name)) << name << " is not this server's to delete";
}

// No row length (no readable .CFG). A missing .CFG counts as a removed database: only a year with a journal is failed. An unreadable one fails every
// year with freeze state, and nothing is read from such a file: its bytes cannot be told apart from images.
TEST_F(FrozenFileTest, OpenDatabaseDirWithoutARowLengthFailsTheYearsItCannotProtect) {
    ASSERT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kFrozen);
    FreezeRegistry::Instance().Clear();
    const std::string dir = fs::path(path).parent_path().string();
    const auto year_path = [&](unsigned short) { return path; };
    EXPECT_EQ(OpenDatabaseDir(dir, 0, year_path, /*config_missing=*/true), 0u);
    EXPECT_EQ(FreezeRegistry::Instance().Find(path), nullptr);
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());

    EXPECT_EQ(OpenDatabaseDir(dir, 0, year_path), 0u);
    const auto failed = FreezeRegistry::Instance().Find(path);
    ASSERT_TRUE(failed && failed->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    char byte = 0;
    EXPECT_EQ(Pread(path, fd, &byte, 1, 0), -1);
}

// A directory that cannot be listed stops start-up (its frozen blocks are unknown), except a filesystem's lost+found that cannot even be searched.
TEST_F(FrozenFileTest, OpenDatabaseDirSkipsOnlyALostAndFoundItCannotSearch) {
    if (geteuid() == 0) GTEST_SKIP() << "root lists every directory";
    const auto year_path = [&](unsigned short) { return path; };
    for (const char *name : {"lost+found", "SOMEDB"}) {
        const fs::path locked = fs::path(path).parent_path() / name;
        ASSERT_TRUE(fs::create_directory(locked));
        fs::permissions(locked, fs::perms::none);
        if (std::string(name) == "lost+found") {
            EXPECT_EQ(OpenDatabaseDir(locked.string(), ROW_LENGTH, year_path), 0u);
        } else {
            EXPECT_THROW((void)OpenDatabaseDir(locked.string(), ROW_LENGTH, year_path), std::runtime_error) << name;
        }
        fs::permissions(locked, fs::perms::owner_write | fs::perms::owner_exec);
        EXPECT_THROW((void)OpenDatabaseDir(locked.string(), ROW_LENGTH, year_path), std::runtime_error) << name << " searchable, not listable";
        fs::permissions(locked, fs::perms::owner_all);
    }
}

// A year whose data file cannot be opened is failed with nothing known about its blocks: no reader takes its bytes for rows, even once the file can
// be opened again.
TEST_F(FrozenFileTest, AYearFailedWithoutARowCountRefusesEveryReader) {
    if (geteuid() == 0) GTEST_SKIP() << "root opens every file";
    ASSERT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kFrozen);
    FreezeRegistry::Instance().Clear();
    fs::permissions(path, fs::perms::none);
    EXPECT_EQ(OpenDatabaseDir(fs::path(path).parent_path().string(), ROW_LENGTH, [&](unsigned short) { return path; }), 0u);
    fs::permissions(path, fs::perms::owner_read | fs::perms::owner_write);
    const auto failed = FreezeRegistry::Instance().Find(path);
    ASSERT_TRUE(failed && failed->failed());
    std::string row(ROW_LENGTH, '\0');
    EXPECT_EQ(Pread(path, fd, row.data(), row.size(), 0), -1);
    uint64_t visited = 0;
    EXPECT_FALSE(ForEachDataRowFrozen(path, fd, rows, ROW_LENGTH, [&](uint64_t, const char *) { ++visited; }));
    EXPECT_EQ(visited, 0u);
    void *base = mmap(nullptr, rows * ROW_LENGTH, PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(base, MAP_FAILED);
    EXPECT_THROW(xstore::scanlock::ScanUnderReadLock(
                     path, base, 0, ROW_LENGTH * 100, ROW_LENGTH, 0, [&](const char *, unsigned long long, unsigned long long) {
                         ++visited;
                         return true;
                     },
                     [] {}),
                 std::runtime_error);
    EXPECT_EQ(visited, 0u);
    munmap(base, rows * ROW_LENGTH);
}

// A data file name that exists but leads nowhere is not a removed year: its journal is kept and the year failed.
TEST_F(FrozenFileTest, ADanglingDataFileLinkDoesNotMakeItsJournalAnOrphan) {
    FreezeRegistry::Instance().Clear();
    const fs::path dir = fs::path(path).parent_path();
    const std::string linked = (dir / "2024.XSTORE").string();
    fs::create_symlink(dir / "not_mounted" / "2024.XSTORE", linked);
    std::ofstream(dir / "2024.fjr") << "journal";
    EXPECT_EQ(OpenDatabaseDir(dir.string(), ROW_LENGTH, [&](unsigned short year) { return year == 2024 ? linked : path; }), 0u);
    EXPECT_TRUE(fs::exists(dir / "2024.fjr"));
    const auto failed = FreezeRegistry::Instance().Find(linked);
    ASSERT_TRUE(failed && failed->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
}

// Only running out of memory and filesystem errors become a failed year: anything else (here an injected crash during the redo) propagates.
TEST_F(FrozenFileTest, ACrashInjectedDuringStartUpRecoveryPropagates) {
    SetStepHookForTests([](Step step) {
        if (step == Step::kJournalWritten) throw CrashInjected{};
    });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 0), CrashInjected);
    FreezeRegistry::Instance().Clear();
    SetStepHookForTests([](Step step) {
        if (step == Step::kDataWritten) throw std::logic_error("crash during the redo");
    });
    EXPECT_THROW((void)OpenDatabaseDir(fs::path(path).parent_path().string(), ROW_LENGTH, [&](unsigned short) { return path; }), std::logic_error);
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned()) << "a crash runs no fail-stop";
}

// A freeze file of a removed year that cannot be deleted: the path is fail-stopped, so a year created again under the name is refused writers.
TEST_F(FrozenFileTest, AnOrphanFreezeFileThatCannotBeDeletedFailStopsItsPath) {
    FreezeRegistry::Instance().Clear();
    const std::string gone = (fs::path(path).parent_path() / "2024.XSTORE").string();
    fs::create_directories(fs::path(path).parent_path() / "2024.fjr" / "x");   // unlink() cannot remove a directory
    EXPECT_FALSE(RemoveYearFreezeFiles(gone));
    const auto failed = FreezeRegistry::Instance().Find(gone);
    ASSERT_TRUE(failed && failed->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    const uint64_t row_offset = 0;
    EXPECT_THROW((void)LockThawedRows(gone, fd, &row_offset, 1, ROW_LENGTH, [] {}, [] {}, NotRemoved), std::runtime_error);
}

TEST_F(FrozenFileTest, FreezingTwiceAndFreezingHolesOrBlocksOutsideTheFileAreHandled) {
    ASSERT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kFrozen);
    EXPECT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kAlreadyFrozen);
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t hole_block = g.BlockOfRow(rows - 1);
    EXPECT_EQ(FreezeBlock(fd, *map, hole_block), FreezeResult::kNotCompressible) << "all-zero rows are already free: nothing to gain";
    EXPECT_EQ(FreezeBlock(fd, *map, g.BlockCountForRows(rows) + 5), FreezeResult::kNotFreezable);
}

TEST_F(FrozenFileTest, AChooserNamesOnlyAFrozenBlocksMethodAndAHoleBlockTakesNoSample) {
    MethodChooser chooser;
    chooser.frozen_with = Method::kColumns;   // not offered below: only a frozen block can replace it
    Options options;
    options.chooser = &chooser;
    options.methods = MethodBit(Method::kShuffle);
    EXPECT_EQ(FreezeBlock(fd, *map, Geometry::For(ROW_LENGTH).BlockOfRow(rows - 1), options), FreezeResult::kNotCompressible);
    EXPECT_EQ(chooser.encoded, 0u) << "an all-zero block is not encoded: the next block is still the first sample";
    EXPECT_EQ(chooser.frozen_with, Method::kColumns);

    options.min_ratio = 1e9;   // encoded, and no image saves enough
    EXPECT_EQ(FreezeBlock(fd, *map, 0, options), FreezeResult::kNotCompressible);
    EXPECT_EQ(chooser.encoded, 1u);
    EXPECT_EQ(chooser.current, Method::kShuffle);
    EXPECT_EQ(chooser.frozen_with, Method::kColumns);

    options.min_ratio = DefaultMinRatio();
    EXPECT_EQ(FreezeBlock(fd, *map, 0, options), FreezeResult::kFrozen);
    EXPECT_EQ(chooser.encoded, 2u);
    EXPECT_EQ(chooser.frozen_with, Method::kShuffle);
}

TEST_F(FrozenFileTest, NextBlockWithDataSkipsTheHolesOfASparseFile) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    EXPECT_EQ(NextBlockWithData(fd, *map, 0), 0u);
    const uint64_t last_data_block = g.BlockOfRow(filled - 1);
    const uint64_t first_hole_block = last_data_block + 1;
    const uint64_t next = NextBlockWithData(fd, *map, first_hole_block);
    EXPECT_EQ(next, map->block_count()) << "nothing but holes after the last row";
    EXPECT_EQ(NextBlockWithData(fd, *map, map->block_count() + 3), map->block_count());
}

TEST_F(FrozenFileTest, ThawRestoresTheExactBytesAndKeepsTheFileSparse) {
    for (uint64_t b = 0; b < 6; ++b) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    ASSERT_EQ(ThawBlock(fd, *map, 2), true);
    ASSERT_EQ(ThawBlock(fd, *map, 2), true) << "thawing a raw block is not an error";
    EXPECT_FALSE(map->IsFrozen(2));
    EXPECT_EQ(ReadAllRaw(), snapshot);
    for (uint64_t b = 0; b < 6; ++b) ASSERT_TRUE(ThawBlock(fd, *map, b));
    ASSERT_EQ(fdatasync(fd), 0);
    EXPECT_EQ(ReadAll(), snapshot) << "the file is byte-identical to the original once everything is thawed";
    EXPECT_FALSE(FreezeRegistry::Any());
    EXPECT_FALSE(fs::exists(FreezeMap::FrzPath(path))) << "nothing frozen: no .frz";
}

TEST_F(FrozenFileTest, ThawingABlockWithHolesInsideDoesNotAllocateTheZeroPages) {
    // A block whose second half is holes: after freeze + thaw the zero pages must still be holes.
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t block = g.BlockOfRow(filled - 10);   // the boundary block: live rows, then holes
    ASSERT_LT(g.FirstRow(block), filled);
    ASSERT_GT(g.FirstRow(block) + g.RowCount(block), filled) << "the test needs a block that holds both";
    ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    ASSERT_TRUE(ThawBlock(fd, *map, block));
    ASSERT_EQ(fdatasync(fd), 0);
    const uint64_t after = DiskBytes();
    // Reference: the same file untouched by freeze/thaw has this much on disk.
    EXPECT_EQ(ReadAll(), snapshot);
    const std::string copy = (fs::current_path() / "reference.bin").string();
    const int ref = open(copy.c_str(), O_RDWR | O_CREAT, 0644);
    ASSERT_GE(ref, 0);
    ASSERT_EQ(ftruncate(ref, static_cast<off_t>(snapshot.size())), 0);
    for (uint64_t r = 0; r < filled; ++r) {
        ASSERT_EQ(pwrite(ref, snapshot.data() + r * ROW_LENGTH, ROW_LENGTH, static_cast<off_t>(r * ROW_LENGTH)), static_cast<ssize_t>(ROW_LENGTH));
    }
    fdatasync(ref);
    struct stat st {};
    fstat(ref, &st);
    close(ref);
    EXPECT_LE(after, static_cast<uint64_t>(st.st_blocks) * 512 + 8192) << "within a couple of pages of a file that never had a block frozen";
}

// The protocol, crashed after each step in turn. After the "crash" the in-memory state is thrown away, the files are reloaded, the journal is
// redone, and every row must read back as it was: the freeze is either complete or the block is still raw, never half of one.
TEST_F(FrozenFileTest, AFreezeCrashedAtAnyStepIsRecoveredToTheSameRows) {
    for (const Step crash_after : {Step::kJournalWritten, Step::kDataWritten, Step::kHolePunched, Step::kDataSynced, Step::kMapSaved}) {
        FreshFile();   // a fresh file and map for every step
        SetStepHookForTests([&](Step step) { if (step == crash_after) throw CrashInjected{}; });
        EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected) << "step " << static_cast<int>(crash_after);
        SetStepHookForTests({});
        EXPECT_FALSE(map->failed()) << "a crash runs no fail-stop code";
        EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
        Restart();
        EXPECT_EQ(ReadAllRaw(), snapshot) << "after a crash following step " << static_cast<int>(crash_after);
        EXPECT_TRUE(map->IsFrozen(1)) << "a journalled freeze is completed by the recovery (step " << static_cast<int>(crash_after) << ")";
    }
}

TEST_F(FrozenFileTest, AThawCrashedAtAnyStepIsRecoveredToTheSameRows) {
    for (const bool frz_gone : {false, true}) {   // true: an earlier thaw already removed the .frz
        for (const Step crash_after : {Step::kJournalWritten, Step::kDataWritten, Step::kDataSynced, Step::kMapSaved}) {
            SCOPED_TRACE("frz gone " + std::to_string(frz_gone) + ", step " + std::to_string(static_cast<int>(crash_after)));
            FreshFile();
            ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
            ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
            if (frz_gone) { ASSERT_TRUE(ThawBlock(fd, *map, 2)); }
            SetStepHookForTests([&](Step step) { if (step == crash_after) throw CrashInjected{}; });
            EXPECT_THROW((void)ThawBlock(fd, *map, 1), CrashInjected);
            SetStepHookForTests({});
            EXPECT_FALSE(map->failed()) << "a crash runs no fail-stop code";
            Restart();
            EXPECT_EQ(ReadAllRaw(), snapshot);
            EXPECT_FALSE(map->IsFrozen(1)) << "a journalled thaw is completed by the recovery";
            EXPECT_EQ(map->IsFrozen(2), !frz_gone);
        }
    }
}

// A thaw removes the .frz (a cache of the blocks) instead of rewriting it, durably and before it clears its journal.
TEST_F(FrozenFileTest, AThawRemovesTheFrzBeforeItClearsTheJournalAndARestartRebuildsTheSameMap) {
    for (const uint64_t block : Blocks{1, 2, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    ASSERT_TRUE(FreezeMap::FrzExists(path));
    bool checked = false;
    SetStepHookForTests([&](Step step) {
        if (step != Step::kMapSaved) return;
        checked = true;
        EXPECT_FALSE(FreezeMap::FrzExists(path)) << "gone before the journal clear";
        EXPECT_FALSE(JournalBytes().empty()) << "the journal still holds the record";
    });
    ASSERT_TRUE(ThawBlock(fd, *map, 2));
    SetStepHookForTests({});
    EXPECT_TRUE(checked);
    const uint32_t length_1 = map->FrozenLength(1), length_9 = map->FrozenLength(ZONE1 + 1);
    const uint64_t sequence_1 = map->Sequence(1), sequence_9 = map->Sequence(ZONE1 + 1);
    Restart();
    EXPECT_EQ(map->FrozenCount(), 2u);
    EXPECT_EQ(map->FrozenLength(1), length_1);
    EXPECT_EQ(map->FrozenLength(ZONE1 + 1), length_9);
    EXPECT_EQ(map->Sequence(1), sequence_1);
    EXPECT_EQ(map->Sequence(ZONE1 + 1), sequence_9);
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

// The removal runs only when the file may exist: after a freeze, not after another thaw.
TEST_F(FrozenFileTest, OnlyTheFirstThawAfterASaveRemovesTheFrz) {
    int removals = 0, saves = 0;
    for (const uint64_t block : Blocks{1, 2, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    SetFaultHookForTests([&](FaultPoint point) {
        if (point == FaultPoint::kCommitRemove) ++removals;
        if (point == FaultPoint::kSave) ++saves;
        return false;
    });
    ASSERT_TRUE(ThawBlock(fd, *map, 1));
    EXPECT_EQ(removals, 1);
    ASSERT_TRUE(ThawBlock(fd, *map, 2));
    EXPECT_EQ(removals, 1) << "already known to be gone";
    EXPECT_EQ(saves, 0) << "a thaw never saves";
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    EXPECT_TRUE(FreezeMap::FrzExists(path));
    ASSERT_TRUE(ThawBlock(fd, *map, ZONE1 + 1));
    EXPECT_EQ(removals, 2) << "the freeze wrote it again";
    EXPECT_FALSE(FreezeMap::FrzExists(path));
}

TEST_F(FrozenFileTest, AShutdownWriteBackListsExactlyTheStillFrozenBlocks) {
    for (const uint64_t block : Blocks{1, 2, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    ASSERT_TRUE(ThawBlock(fd, *map, 2));
    ASSERT_FALSE(FreezeMap::FrzExists(path));
    FreezeRegistry::Instance().SaveRemovedFrz();
    ASSERT_TRUE(FreezeMap::FrzExists(path));
    {
        FreezeMap saved(path, ROW_LENGTH, rows);
        ASSERT_TRUE(saved.Load());
        for (uint64_t block = 0; block < saved.block_count(); ++block) EXPECT_EQ(saved.FrozenLength(block), map->FrozenLength(block)) << "block " << block;
    }
    ASSERT_TRUE(ThawBlock(fd, *map, 1));
    EXPECT_FALSE(FreezeMap::FrzExists(path)) << "a thaw after the write-back removes it again";
}

TEST_F(FrozenFileTest, AFreezeRemovesTheFrzBeforeItClearsTheJournalAndTheRunWritesItBackOnce) {
    ASSERT_EQ(xstore::frozen::FreezeBlock(fd, *map, 0, Options{}), FreezeResult::kFrozen);
    SaveAfterRun(*map);
    ASSERT_TRUE(FreezeMap::FrzExists(path));
    bool checked = false;
    int saves = 0;
    SetFaultHookForTests([&](FaultPoint point) {
        if (point == FaultPoint::kSave) ++saves;
        return false;
    });
    SetStepHookForTests([&](Step step) {
        if (step != Step::kMapSaved) return;
        checked = true;
        EXPECT_FALSE(FreezeMap::FrzExists(path)) << "gone before the journal clear";
        EXPECT_FALSE(JournalBytes().empty()) << "the journal still holds the record";
    });
    ASSERT_EQ(xstore::frozen::FreezeBlock(fd, *map, 1, Options{}), FreezeResult::kFrozen);
    SetStepHookForTests({});
    ASSERT_EQ(xstore::frozen::FreezeBlock(fd, *map, 2, Options{}), FreezeResult::kFrozen);
    EXPECT_TRUE(checked);
    EXPECT_EQ(saves, 0) << "a freeze never saves";
    EXPECT_FALSE(FreezeMap::FrzExists(path));
    SaveAfterRun(*map);
    EXPECT_EQ(saves, 1);
    FreezeMap saved(path, ROW_LENGTH, rows);
    ASSERT_TRUE(saved.Load());
    for (uint64_t block = 0; block < saved.block_count(); ++block) EXPECT_EQ(saved.FrozenLength(block), map->FrozenLength(block)) << "block " << block;
}

TEST_F(FrozenFileTest, AThawThatWaitsDuringAFreezeRunsBeforeTheNextFreeze) {
    ASSERT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen);
    std::thread writer;
    SetStepHookForTests([&](Step step) {   // in the first freeze below, which holds the file's lock here
        if (step != Step::kJournalWritten || writer.joinable()) return;
        writer = std::thread([&] { EXPECT_TRUE(ThawBlock(fd, *map, 4)); });
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (map->op_mutex().HoldersAndWaitersForTests() < 2 && std::chrono::steady_clock::now() < deadline) std::this_thread::yield();
        EXPECT_EQ(map->op_mutex().HoldersAndWaitersForTests(), 2u) << "the thaw is waiting for the file";
    });
    EXPECT_EQ(xstore::frozen::FreezeBlock(fd, *map, 0, Options{}), FreezeResult::kFrozen);
    EXPECT_EQ(xstore::frozen::FreezeBlock(fd, *map, 1, Options{}), FreezeResult::kFrozen);   // straight back for it, like a Freeze call's loop
    EXPECT_FALSE(map->IsFrozen(4)) << "the waiting thaw goes first";
    ASSERT_TRUE(writer.joinable());
    writer.join();
    SetStepHookForTests({});
}

TEST_F(FrozenFileTest, ADirectorySyncFailureInTheWriteBackAfterARunFailStops) {
    ASSERT_EQ(xstore::frozen::FreezeBlock(fd, *map, 0, Options{}), FreezeResult::kFrozen);
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kSaveDirSync; });
    SaveAfterRun(*map);
    SetFaultHookForTests({});
    EXPECT_TRUE(map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned()) << "writers are live: no refused record may be trimmed";
}

TEST_F(FrozenFileTest, AShutdownWriteBackSkipsFullyThawedFailedAndRetiredMaps) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_TRUE(ThawBlock(fd, *map, 1));
    FreezeRegistry::Instance().SaveRemovedFrz();
    EXPECT_FALSE(FreezeMap::FrzExists(path)) << "nothing frozen";

    const auto freeze_two_thaw_one = [&] {
        FreshFile();
        ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
        ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
        ASSERT_TRUE(ThawBlock(fd, *map, 2));
    };
    freeze_two_thaw_one();
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kDataSync; });
    EXPECT_FALSE(ThawBlock(fd, *map, 1));
    SetFaultHookForTests({});
    ASSERT_TRUE(map->failed());
    FreezeRegistry::Instance().SaveRemovedFrz();
    EXPECT_FALSE(FreezeMap::FrzExists(path)) << "failed";

    freeze_two_thaw_one();
    FreezeRegistry::Instance().RetirePrefix(path);
    FreezeRegistry::Instance().SaveRemovedFrz();
    EXPECT_FALSE(FreezeMap::FrzExists(path)) << "retired";
}

// A .frz that survived and lists a thawed block would read its raw rows as a damaged image: a removal that fails is fail-stop.
TEST_F(FrozenFileTest, AThawWhoseFrzRemovalFailsFailsTheFileAndARestartCompletesIt) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kCommitRemove; });
    EXPECT_FALSE(ThawBlock(fd, *map, 1));
    SetFaultHookForTests({});
    EXPECT_FALSE(map->IsFrozen(1)) << "the rows were written and published when the thaw wrote them; the failure is in the settle";
    ExpectFailStopped();
    Restart();
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(2));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

// A real crash can tear the data write itself (the in-process crash above cannot: its pwrite is whole). Only the journal redo brings such a block back.
TEST_F(FrozenFileTest, ATornDataWriteIsRedoneFromTheJournal) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t offset = g.ByteOffset(1);
    const std::string raw = snapshot.substr(static_cast<size_t>(offset), static_cast<size_t>(g.ByteLength(1)));

    // Freeze: only the first half of the image reached the disk; the old rows are still behind it.
    SetStepHookForTests([&](Step step) { if (step == Step::kDataWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    BlockHeader header;
    ASSERT_EQ(pread(fd, &header, sizeof header, static_cast<off_t>(offset)), static_cast<ssize_t>(sizeof header));
    const size_t half = (BLOCK_HEADER_BYTES + header.compressed_length) / 2;
    ASSERT_EQ(pwrite(fd, raw.data() + half, raw.size() - half, static_cast<off_t>(offset + half)), static_cast<ssize_t>(raw.size() - half));
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot) << "a torn image write is redone";

    // Thaw: only the first half of the raw rows reached the disk; the rest of the range is still the frozen block's hole.
    SetStepHookForTests([&](Step step) { if (step == Step::kDataWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)ThawBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    const uint64_t page_half = (offset + raw.size() / 2 + 4095) / 4096 * 4096;
    ASSERT_EQ(fallocate64(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, static_cast<off64_t>(page_half), static_cast<off64_t>(offset + raw.size() - page_half)), 0);
    Restart();
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot) << "a torn raw-row write is redone";
}

TEST_F(FrozenFileTest, AJournalOfSeveralThawRecordsIsRedoneInOrder) {
    const std::string a = CrashedThawRecord(1), b = CrashedThawRecord(2);
    ASSERT_NE(a, b);
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    WriteJournalBytes(a + b);
    const RecoveryResult result = RestartWithoutCheck();
    EXPECT_TRUE(result.ok);
    EXPECT_TRUE(result.recovered);
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(2));
    EXPECT_EQ(ReadAllRaw(), snapshot);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
}

TEST_F(FrozenFileTest, ATornRecordBehindWholeOnesIsDroppedAndTheWholeOnesAreRedone) {
    const std::string a = CrashedThawRecord(1), b = CrashedThawRecord(2);
    for (const size_t cut : {size_t{1}, size_t{20}, size_t{39}, size_t{40}, size_t{41}, b.size() / 2, b.size() - 1}) {
        ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen) << cut;
        ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen) << cut;
        WriteJournalBytes(a + b.substr(0, cut));
        const RecoveryResult result = RestartWithoutCheck();
        EXPECT_TRUE(result.ok) << cut;
        EXPECT_TRUE(result.recovered) << cut;
        EXPECT_FALSE(map->IsFrozen(1)) << "the whole record is redone: " << cut;
        EXPECT_TRUE(map->IsFrozen(2)) << "the torn one never happened: " << cut;
        EXPECT_EQ(ReadAllRaw(), snapshot) << cut;
        EXPECT_EQ(fs::file_size(JournalFile()), 0u) << cut;
        ASSERT_TRUE(ThawBlock(fd, *map, 2)) << cut;   // back to raw for the next cut
    }
}

TEST_F(FrozenFileTest, ARecordWithABadChecksumInTheMiddleOfTheJournalIsKeptAndFailsTheFile) {
    const std::string a = CrashedThawRecord(1), b = CrashedThawRecord(2);
    std::string damaged = b;
    damaged[damaged.size() / 2] = static_cast<char>(damaged[damaged.size() / 2] ^ 0x5a);
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    const std::string journal = a + damaged + a;
    WriteJournalBytes(journal);
    const RecoveryResult result = RestartWithoutCheck();
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(map->failed());
    EXPECT_EQ(JournalBytes(), journal) << "kept for a person to look at";
    EXPECT_TRUE(map->IsFrozen(1)) << "nothing was redone";
}

TEST_F(FrozenFileTest, AThawLeavesItsRecordLiveUntilItIsSettled) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    std::map<FaultPoint, int> calls;
    SetFaultHookForTests([&](FaultPoint point) { ++calls[point]; return false; });
    const std::array<uint64_t, 2> blocks{1, 2};
    EXPECT_TRUE(ThawBlocks(fd, *map, blocks));
    EXPECT_EQ(calls[FaultPoint::kDataSync], 0);
    EXPECT_EQ(calls[FaultPoint::kJournalClear], 0);
    EXPECT_EQ(map->PendingThaws(), 2u);
    EXPECT_GT(fs::file_size(JournalFile()), 0u);
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(2));
    EXPECT_EQ(ReadAll(), snapshot) << "the rows are in the file";
    EXPECT_TRUE(FreezeMap::FrzExists(path)) << "its removal belongs to the settle";
    std::vector<std::string> pending;
    FreezeRegistry::Instance().PendingThawPaths(pending);
    EXPECT_EQ(pending, std::vector<std::string>{path});
    EXPECT_EQ(SettlePendingThaws(path), SettleResult::kSettled);
    SetFaultHookForTests({});
    EXPECT_EQ(calls[FaultPoint::kDataSync], 1);
    EXPECT_EQ(calls[FaultPoint::kJournalClear], 1);
    EXPECT_EQ(map->PendingThaws(), 0u);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_FALSE(FreezeMap::FrzExists(path));
    EXPECT_EQ(SettlePendingThaws(path), SettleResult::kNothing);
    pending.clear();
    FreezeRegistry::Instance().PendingThawPaths(pending);
    EXPECT_TRUE(pending.empty());
}

TEST_F(FrozenFileTest, ThawsAppendTheirRecordsAndARestartRedoesAllOfThem) {
    for (const uint64_t block : {1u, 2u, 4u}) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    const std::array<uint64_t, 1> one{1}, two{2};
    ASSERT_TRUE(ThawBlocks(fd, *map, one));
    const uintmax_t after_first = fs::file_size(JournalFile());
    ASSERT_TRUE(ThawBlocks(fd, *map, two));
    EXPECT_GT(fs::file_size(JournalFile()), after_first) << "the second record is appended, not written over the first";
    EXPECT_EQ(map->PendingThaws(), 2u);
    Restart();   // a crash: nothing was settled
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(2));
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(ReadAllRaw(), snapshot);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
}

TEST_F(FrozenFileTest, AFreezeSettlesThePendingThawsFirst) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const std::array<uint64_t, 1> one{1};
    ASSERT_TRUE(ThawBlocks(fd, *map, one));
    ASSERT_EQ(map->PendingThaws(), 1u);
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    EXPECT_FALSE(map->failed());
    EXPECT_EQ(map->PendingThaws(), 0u);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(2));
    Restart();
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(2));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AMapWithPendingThawsIsNotReplacedByAnotherLayout) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const std::array<uint64_t, 1> one{1};
    ASSERT_TRUE(ThawBlocks(fd, *map, one));
    EXPECT_EQ(FreezeRegistry::Instance().GetOrCreate(path, ROW_LENGTH, rows + 100), map);
    EXPECT_EQ(SettlePendingThaws(path), SettleResult::kSettled);
    EXPECT_NE(FreezeRegistry::Instance().GetOrCreate(path, ROW_LENGTH, rows + 100), map);
}

TEST_F(FrozenFileTest, TheCheckpointCycleSettlesBeforeItMayTrimAndAWriteAfterTheThawSurvivesARestart) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const std::array<uint64_t, 1> one{1};
    ASSERT_TRUE(ThawBlocks(fd, *map, one));
    const char marker = 0x7e;   // a "later write" into the thawed block
    ASSERT_EQ(pwrite(fd, &marker, 1, static_cast<off_t>(Geometry::For(ROW_LENGTH).ByteOffset(1) + 3 * ROW_LENGTH + 1)), 1);
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    EXPECT_EQ(map->PendingThaws(), 0u);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    const std::string written = ReadAll();
    ASSERT_NE(written, snapshot);
    Restart();
    EXPECT_EQ(ReadAll(), written) << "no live record is left to redo over the later write";
}

TEST_F(FrozenFileTest, ACycleWhoseSettleFailsDoesNotAdvanceAndFailsTheFile) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const std::array<uint64_t, 1> one{1};
    ASSERT_TRUE(ThawBlocks(fd, *map, one));
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kJournalClear; });
    EXPECT_FALSE(walring::Checkpointer::Instance().RunCycle());
    SetFaultHookForTests({});
    ExpectFailStopped();
    Restart();
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, ASyncOfTheFileForAReplayOrADirectWriteSettlesItsThawsFirst) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const std::array<uint64_t, 1> one{1};
    ASSERT_TRUE(ThawBlocks(fd, *map, one));
    ASSERT_EQ(map->PendingThaws(), 1u);
    EXPECT_TRUE(walring::Checkpointer::Instance().SyncPathsForReplay({path}));
    EXPECT_EQ(map->PendingThaws(), 0u);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
}

TEST_F(FrozenFileTest, ATornJournalRecordIsIgnoredAndTheBlockStaysAsItWas) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    SetStepHookForTests([&](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)ThawBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    const std::string journal = JournalFile();
    ASSERT_TRUE(fs::exists(journal));
    fs::resize_file(journal, fs::file_size(journal) / 2);   // power failed while the record was being written: its checksum cannot match
    Restart();
    EXPECT_TRUE(map->IsFrozen(1)) << "the data file was never touched, the block is still frozen";
    EXPECT_EQ(ReadAllRaw(), snapshot);
    EXPECT_FALSE(fs::exists(journal) && fs::file_size(journal) != 0) << "the torn record is discarded";
}

TEST_F(FrozenFileTest, ATornFreezeRecordLeavesTheBlockRaw) {
    SetStepHookForTests([&](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    // A torn tail and, separately, one flipped payload byte with the full length: both fail the checksum.
    const std::string whole = JournalBytes();
    for (const bool flip : {false, true}) {
        {
            std::ofstream out(JournalFile(), std::ios::binary | std::ios::trunc);
            std::string bytes = whole;
            if (flip) bytes[bytes.size() - 7] = static_cast<char>(bytes[bytes.size() - 7] ^ 0x20);
            else bytes.resize(bytes.size() - 100);
            out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
        }
        Restart();
        EXPECT_FALSE(map->IsFrozen(1));
        EXPECT_EQ(ReadAllRaw(), snapshot);
        EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    }
}

TEST_F(FrozenFileTest, ACorruptFrzFileIsRebuiltFromTheBlocksAtRestart) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen);
    {
        std::fstream f(FreezeMap::FrzPath(path), std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(44);
        f.put('\x7e');
    }
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, ADamagedImageReadsAsAbsentRowsAndIsReportedNotThrown) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const Geometry g = Geometry::For(ROW_LENGTH);
    char byte = 0;
    ASSERT_EQ(pread(fd, &byte, 1, static_cast<off_t>(g.ByteOffset(1) + 100)), 1);
    byte = static_cast<char>(byte ^ 0x55);
    ASSERT_EQ(pwrite(fd, &byte, 1, static_cast<off_t>(g.ByteOffset(1) + 100)), 1);
    std::string raw;
    EXPECT_FALSE(ReadBlockRaw(fd, *map, 1, raw)) << "the CRC catches it";
}

// ---- D1: failures after the journal record is durable ----

TEST_F(FrozenFileTest, AFreezeWhoseDataWriteFailsPutsTheRawRowsBackAndClearsTheJournal) {
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kDataWrite; });
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kError);
    SetFaultHookForTests({});
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned()) << "not a sync error: undone, nothing poisoned";
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_EQ(ReadAll(), snapshot) << "the raw rows are back in the file";
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen) << "the file is usable afterwards";
    Restart();
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AFreezeWhoseRestoreAlsoFailsFailsTheFileAndARestartRecoversIt) {
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kDataWrite || point == FaultPoint::kRestoreWrite; });
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kError);
    SetFaultHookForTests({});
    ExpectFailStopped();
    Restart();
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_TRUE(map->IsFrozen(1)) << "the journalled freeze is redone";
    EXPECT_EQ(ReadAllRaw(), snapshot);
    EXPECT_EQ(TotalFrozenBlocks().load(), 1u) << "the failed map's count left with it";
}

TEST_F(FrozenFileTest, AFailedSyncAfterTheJournalIsNeverRetriedButFailsTheFile) {
    for (const bool thaw : {false, true}) {
        for (const FaultPoint point : {FaultPoint::kJournalSync, FaultPoint::kDataSync, FaultPoint::kJournalClear}) {
            FreshFile();
            if (thaw) { ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen); }
            int calls = 0;   // the failing sync must be called exactly once: a retry could report success for pages the kernel dropped
            SetFaultHookForTests([point, &calls](FaultPoint p) {
                if (p != point) return false;
                ++calls;
                return true;
            });
            if (thaw) { EXPECT_FALSE(ThawBlock(fd, *map, 1)) << "point " << static_cast<int>(point); }
            else { EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kError) << "point " << static_cast<int>(point); }
            SetFaultHookForTests({});
            EXPECT_EQ(calls, 1) << (thaw ? "thaw" : "freeze") << ", point " << static_cast<int>(point);
            ExpectFailStopped();
            Restart();
            EXPECT_EQ(ReadAllRaw(), snapshot) << "point " << static_cast<int>(point);
        }
    }
}

// The .fjr is truncated between operations, never unlinked: its directory entry is synced by the first record a map writes, not by every one.
TEST_F(FrozenFileTest, TheJournalDirectoryIsSyncedOncePerMapAndAgainForANewFile) {
    int syncs = 0;
    const auto count_syncs = [&syncs](FaultPoint point) {
        if (point == FaultPoint::kJournalSync) ++syncs;
        return false;
    };
    SetFaultHookForTests(count_syncs);
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    EXPECT_EQ(syncs, 2) << "the record and the new directory entry";
    syncs = 0;
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    ASSERT_TRUE(ThawBlock(fd, *map, 1));
    EXPECT_EQ(syncs, 2) << "one per record";
    ASSERT_TRUE(fs::remove(JournalFile()));
    syncs = 0;
    ASSERT_TRUE(ThawBlock(fd, *map, 2));
    EXPECT_EQ(syncs, 2) << "a new file: its entry is synced again";
    SetFaultHookForTests({});
    Restart();
    SetFaultHookForTests(count_syncs);
    syncs = 0;
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    EXPECT_EQ(syncs, 2) << "a fresh map does not know the entry is durable";
}

TEST_F(FrozenFileTest, AThawThatFailsAfterItsJournalRestoresTheImageOrFailsTheFile) {
    // Data write fails, the image is written back: the block stays frozen and readable, nothing is failed.
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kDataWrite; });
    EXPECT_FALSE(ThawBlock(fd, *map, 1));
    SetFaultHookForTests({});
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_FALSE(map->failed());
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_EQ(ReadAllRaw(), snapshot);
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot);

    // Every other failure after the journal: the file fails, a restart completes the thaw. The map says raw once the rows are written (the settle,
    // which is where a data sync or a journal clear fails, comes after); it still says frozen where the thaw itself failed to put its rows or the image.
    for (const FaultPoint point : {FaultPoint::kRestoreWrite, FaultPoint::kDataSync, FaultPoint::kJournalClear, FaultPoint::kJournalSync}) {
        FreshFile();
        ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
        SetFaultHookForTests([point](FaultPoint p) { return p == point || (point == FaultPoint::kRestoreWrite && p == FaultPoint::kDataWrite); });
        EXPECT_FALSE(ThawBlock(fd, *map, 1)) << "point " << static_cast<int>(point);
        SetFaultHookForTests({});
        EXPECT_EQ(map->IsFrozen(1), point == FaultPoint::kRestoreWrite || point == FaultPoint::kJournalSync) << "point " << static_cast<int>(point);
        ExpectFailStopped();
        Restart();
        EXPECT_EQ(ReadAllRaw(), snapshot) << "point " << static_cast<int>(point);
        EXPECT_FALSE(map->IsFrozen(1)) << "the journalled thaw is redone (point " << static_cast<int>(point) << ")";
    }
}

TEST_F(FrozenFileTest, AFrzSaveFailureIsNotFatalTheBlocksAreTheTruth) {
    ASSERT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen);
    ASSERT_TRUE(FreezeMap::FrzExists(path));
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kSave; });
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    SetFaultHookForTests({});
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(FreezeMap::FrzExists(path)) << "the stale .frz (block 1 raw) is removed, so the restart rebuilds from the blocks";
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AJournalThatCannotBeReadAtStartIsKeptAndFailsTheFile) {
    SetStepHookForTests([&](Step step) { if (step == Step::kDataWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    const std::string journal = JournalBytes();
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kJournalRead; });
    const RecoveryResult result = RestartWithoutCheck();
    SetFaultHookForTests({});
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_EQ(JournalBytes(), journal) << "a read error is not a torn record: the only copy of the rows is kept";
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

// ---- records that must never be applied (F1, C1, I2) ----

// The journal as written by XStore_FrozenFile.cpp: a 40-byte header, `count` 24-byte entries, then each block's bytes. The CRC covers the header
// (crc = 0), the entries and the bytes.
struct TestJournalHeader {
    uint32_t magic, kind, count, row_length;
    uint64_t total_rows, length;
    uint32_t crc, reserved;
};
static_assert(sizeof(TestJournalHeader) == 40);
struct TestJournalEntry {
    uint64_t block, sequence, length;
};
static_assert(sizeof(TestJournalEntry) == 24);

// Writes `journal` (header first) with its CRC computed again.
void WriteSealed(const std::string &file, std::string journal) {
    TestJournalHeader h;
    std::memcpy(&h, journal.data(), sizeof h);
    h.crc = 0;
    std::memcpy(journal.data(), &h, sizeof h);
    uint32_t crc = Crc32cInit();
    crc = Crc32cUpdate(crc, journal.data(), journal.size());
    h.crc = Crc32cFinal(crc);
    std::memcpy(journal.data(), &h, sizeof h);
    std::ofstream(file, std::ios::binary | std::ios::trunc).write(journal.data(), static_cast<std::streamsize>(journal.size()));
}

// A one-block record with a valid checksum, written in place of the journal.
void WriteJournal(const std::string &file, TestJournalHeader h, uint64_t block, uint64_t sequence, const std::string &payload) {
    const TestJournalEntry entry{block, sequence, payload.size()};
    h.count = 1;
    h.length = sizeof entry + payload.size();
    std::string journal(reinterpret_cast<const char *>(&h), sizeof h);
    journal.append(reinterpret_cast<const char *>(&entry), sizeof entry);
    journal += payload;
    WriteSealed(file, std::move(journal));
}

TEST_F(FrozenFileTest, ABatchFreezesEveryBlockUnderOneJournalRecord) {
    int records = 0;
    SetStepHookForTests([&](Step step) { records += step == Step::kJournalWritten; });
    ExpectResults(FreezeBatch({0, 1, 2}), {FreezeResult::kFrozen, FreezeResult::kFrozen, FreezeResult::kFrozen});
    SetStepHookForTests({});
    EXPECT_EQ(records, 1);
    EXPECT_TRUE(JournalBytes().empty());
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, ABatchCrashedAtAnyStepIsRecoveredToTheSameRows) {
    struct Crash { Step step; int occurrence; bool frozen; };
    for (const Crash crash : {Crash{Step::kPrepared, 1, false}, Crash{Step::kJournalWritten, 1, true}, Crash{Step::kDataWritten, 1, true},
                              Crash{Step::kDataWritten, 2, true}, Crash{Step::kHolePunched, 3, true}, Crash{Step::kDataSynced, 1, true},
                              Crash{Step::kMapSaved, 1, true}}) {
        SCOPED_TRACE("step " + std::to_string(static_cast<int>(crash.step)) + " occurrence " + std::to_string(crash.occurrence));
        FreshFile();
        int seen = 0;
        SetStepHookForTests([&](Step step) { if (step == crash.step && ++seen == crash.occurrence) throw CrashInjected{}; });
        EXPECT_THROW((void)FreezeBatch({0, 1, 2}), CrashInjected);
        SetStepHookForTests({});
        Restart();
        EXPECT_EQ(ReadAllRaw(), snapshot);
        for (const uint64_t block : {0u, 1u, 2u}) EXPECT_EQ(map->IsFrozen(block), crash.frozen) << "block " << block;
    }
}

TEST_F(FrozenFileTest, ABlockWrittenBetweenPrepareAndCommitIsCompressedAgain) {
    std::string expected;
    SetStepHookForTests([&](Step step) {
        if (step != Step::kPrepared) return;
        WriteLiveRow(fd, ROW_LENGTH, Geometry::For(ROW_LENGTH).FirstRow(1) + 3);
        expected = ReadAll();
    });
    ExpectResults(FreezeBatch({0, 1}), {FreezeResult::kFrozen, FreezeResult::kFrozen});
    SetStepHookForTests({});
    ASSERT_NE(expected, snapshot);
    EXPECT_EQ(ReadAllRaw(), expected);
}

// Nothing serializes two Freeze calls: the other one's image must never be compressed as rows.
TEST_F(FrozenFileTest, ABlockAnotherCallFrozeBetweenPrepareAndCommitIsLeftAlone) {
    bool done = false;
    SetStepHookForTests([&](Step step) {
        if (step != Step::kPrepared || done) return;
        done = true;
        EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    });
    ExpectResults(FreezeBatch({0, 1, 2}), {FreezeResult::kFrozen, FreezeResult::kAlreadyFrozen, FreezeResult::kFrozen});
    SetStepHookForTests({});
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AFailedImageWriteUndoesThatBlockAndFreezesTheOthers) {
    int punches = 0;
    SetFaultHookForTests([&](FaultPoint point) { return point == FaultPoint::kPunch && ++punches == 2; });
    ExpectResults(FreezeBatch({0, 1, 2}), {FreezeResult::kFrozen, FreezeResult::kError, FreezeResult::kFrozen});
    SetFaultHookForTests({});
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(JournalBytes().empty());
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AFailedUndoInABatchFailsTheFileAndARestartFreezesTheWholeBatch) {
    int punches = 0;
    SetFaultHookForTests([&](FaultPoint point) {
        if (point == FaultPoint::kRestoreWrite) return true;
        return point == FaultPoint::kPunch && ++punches == 2;
    });
    ExpectResults(FreezeBatch({0, 1, 2}), {FreezeResult::kError, FreezeResult::kError, FreezeResult::kError});
    SetFaultHookForTests({});
    EXPECT_TRUE(map->IsFrozen(0));
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(2)) << "never touched";
    ExpectFailStopped();
    Restart();
    for (const uint64_t block : {0u, 1u, 2u}) EXPECT_TRUE(map->IsFrozen(block)) << "block " << block;
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AFailedDataSyncFailsTheFileAndARestartFreezesTheWholeBatch) {
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kDataSync; });
    ExpectResults(FreezeBatch({0, 1, 2}), {FreezeResult::kError, FreezeResult::kError, FreezeResult::kError});
    SetFaultHookForTests({});
    ExpectFailStopped();
    Restart();
    for (const uint64_t block : {0u, 1u, 2u}) EXPECT_TRUE(map->IsFrozen(block)) << "block " << block;
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, ABatchRecordWithOneBadImageWritesNothing) {
    SetStepHookForTests([](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBatch({1, 2}), CrashInjected);
    SetStepHookForTests({});
    std::string journal = JournalBytes();
    journal.back() = static_cast<char>(journal.back() ^ 0x40);   // the second image; the record's own CRC is computed again
    WriteSealed(JournalFile(), journal);
    const RecoveryResult result = RestartWithoutCheck();
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(map->failed());
    EXPECT_EQ(ReadAll(), snapshot) << "not even the good first block";
}

TEST_F(FrozenFileTest, ATornBatchRecordLeavesEveryBlockRaw) {
    SetStepHookForTests([](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBatch({0, 1, 2}), CrashInjected);
    SetStepHookForTests({});
    fs::resize_file(JournalFile(), fs::file_size(JournalFile()) / 2);
    Restart();
    for (const uint64_t block : {0u, 1u, 2u}) EXPECT_FALSE(map->IsFrozen(block));
    EXPECT_EQ(ReadAll(), snapshot);
}

TEST_F(FrozenFileTest, ABatchOfMoreThanTheTunableIsRefused) {
    std::vector<FreezeItem> items(XStoreTunables::FREEZE_BATCH_BLOCKS + 1);
    EXPECT_THROW(xstore::frozen::FreezeBlocks(fd, *map, items), std::invalid_argument);
}

// A frozen block's image with its CRC recomputed after the header was edited.
std::string Reseal(std::string image) {
    BlockHeader h;
    std::memcpy(&h, image.data(), sizeof h);
    h.crc = 0;
    uint32_t crc = Crc32cInit();
    crc = Crc32cUpdate(crc, &h, sizeof h);
    crc = Crc32cUpdate(crc, image.data() + BLOCK_HEADER_BYTES, h.compressed_length);
    h.crc = Crc32cFinal(crc);
    std::memcpy(image.data(), &h, sizeof h);
    return image;
}

TEST_F(FrozenFileTest, AJournalRecordThatDoesNotBelongToTheFileIsRefusedWithoutTouchingIt) {
    SetStepHookForTests([&](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    Options rows_only;
    rows_only.methods = MethodBit(Method::kZstdRows);   // the row-count case below needs a method whose decoder ignores the row count
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1, rows_only), CrashInjected);
    SetStepHookForTests({});
    const std::string good = JournalBytes();
    ASSERT_GT(good.size(), sizeof(TestJournalHeader) + sizeof(TestJournalEntry) + BLOCK_HEADER_BYTES);
    TestJournalHeader base;
    std::memcpy(&base, good.data(), sizeof base);
    TestJournalEntry entry;
    std::memcpy(&entry, good.data() + sizeof base, sizeof entry);
    ASSERT_EQ(base.row_length, ROW_LENGTH);
    ASSERT_EQ(base.total_rows, rows);
    ASSERT_EQ(base.count, 1u);
    const std::string image = good.substr(sizeof base + sizeof entry);
    const Geometry g = Geometry::For(ROW_LENGTH);

    // A real, in-range block that cannot be frozen: the last block of a map one row short of the file (it does not end inside that map). The
    // record is otherwise perfect: a valid image of the block's rows (zeros) with the right row count, and the map's own layout.
    const uint64_t short_rows = rows - 1;
    const uint64_t last = g.BlockCountForRows(short_rows) - 1;
    ASSERT_FALSE(g.Freezable(last, short_rows));
    ASSERT_GE(g.ByteLength(last), XStoreTunables::FREEZE_MIN_BLOCK_BYTES);
    std::string zero_image;
    ASSERT_TRUE(EncodeBlock(Method::kZstdRows, std::string(g.ByteLength(last), '\0').data(), static_cast<uint32_t>(g.ByteLength(last)), static_cast<uint32_t>(g.RowCount(last)),
                            1, nullptr, zero_image));
    std::string wrong_rows = image;
    {
        BlockHeader h;
        std::memcpy(&h, wrong_rows.data(), sizeof h);
        h.row_count += 1;
        std::memcpy(wrong_rows.data(), &h, sizeof h);
        wrong_rows = Reseal(wrong_rows);
        std::string check(g.ByteLength(1), '\0');
        ASSERT_EQ(DecodeBlock(wrong_rows.data(), wrong_rows.size(), static_cast<uint32_t>(check.size()), static_cast<uint32_t>(g.RowCount(1)), check.data()),
                  DecodeStatus::kCorrupt)
            << "the decoder refuses a row count that is not the block's";
    }

    // I2's decode half: the real image with one payload byte flipped, row count intact (only the decoder's CRC check refuses it).
    std::string bad_payload = image;
    bad_payload[BLOCK_HEADER_BYTES + 5] = static_cast<char>(bad_payload[BLOCK_HEADER_BYTES + 5] ^ 0x40);

    // The +1 cases on a block shorter than the cap (the last part of a zone-map block), so the record's own bound refuses them, not the length cap:
    // a valid image of block 7 followed by trailing bytes up to one byte past the block.
    const uint64_t short_block = Geometry::PARTS - 1;
    ASSERT_LT(g.ByteLength(short_block), g.rows_per_part * ROW_LENGTH);
    ASSERT_LT(g.FirstRow(short_block) + g.RowCount(short_block), filled) << "the block holds rows";
    std::string long_image;
    ASSERT_TRUE(EncodeBlock(Method::kZstdRows, snapshot.data() + g.ByteOffset(short_block), static_cast<uint32_t>(g.ByteLength(short_block)),
                            static_cast<uint32_t>(g.RowCount(short_block)), 1, nullptr, long_image));
    long_image.resize(g.ByteLength(short_block) + 1, 'z');

    // C1's row-length half: a record for this map's own geometry in every respect (a valid image of its block 1 at row length 1400, the row count),
    // except the row length it says it was written for.
    constexpr uint16_t OTHER_LENGTH = ROW_LENGTH - 8;
    const Geometry other = Geometry::For(OTHER_LENGTH);
    std::string other_image;
    ASSERT_TRUE(EncodeBlock(Method::kZstdRows, snapshot.data() + other.ByteOffset(1), static_cast<uint32_t>(other.ByteLength(1)), static_cast<uint32_t>(other.RowCount(1)), 1,
                            nullptr, other_image));

    struct Case {
        const char *name;
        uint32_t kind;
        uint64_t block;
        std::string payload;
        uint64_t header_rows = 0;     // 0: the file's
        uint64_t map_rows = 0;        // 0: the file's
        uint16_t map_row_length = ROW_LENGTH;
        uint32_t header_row_length = ROW_LENGTH;
    };
    const std::vector<Case> cases = {
        {"block past the file", 1, map->block_count() + 1, image},
        {"block far past the file", 1, map->block_count() * 1000000, image},
        {"image shorter than a header", 1, 1, std::string(10, 'x')},
        {"image longer than the block (length cap)", 1, 1, std::string(g.ByteLength(1) + 1, 'x')},
        {"valid image with a trailing byte past a short block", 1, short_block, long_image},
        {"thaw one byte short", 2, 1, std::string(g.ByteLength(1) - 1, 'x')},
        {"thaw one byte long (length cap)", 2, 1, std::string(g.ByteLength(1) + 1, 'x')},
        {"thaw one byte past a short block", 2, short_block, std::string(g.ByteLength(short_block) + 1, 'x')},
        {"in-range block that cannot be frozen", 1, last, zero_image, short_rows, short_rows},
        {"another file size (C1)", 1, 1, image, 0, rows + g.rows_per_zone_block},
        {"another row length (C1)", 1, 1, image, 0, 0, OTHER_LENGTH},
        {"a record written for another row length, otherwise valid for this map (C1)", 1, 1, other_image, 0, 0, OTHER_LENGTH, ROW_LENGTH},
        {"image that does not decode (I2)", 1, 1, std::string(200, 'x')},
        {"image with one flipped payload byte (I2)", 1, 1, bad_payload},
        {"image with the wrong row count (I2)", 1, 1, wrong_rows},
    };
    for (const Case &c : cases) {
        TestJournalHeader h = base;
        h.kind = c.kind;
        h.total_rows = c.header_rows == 0 ? rows : c.header_rows;
        h.row_length = c.header_row_length;
        WriteJournal(JournalFile(), h, c.block, entry.sequence, c.payload);
        const std::string journal = JournalBytes();
        const RecoveryResult result = RestartWithoutCheck(c.map_rows, c.map_row_length);
        EXPECT_FALSE(result.ok) << c.name;
        EXPECT_TRUE(map->failed()) << c.name;
        EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned()) << c.name;
        EXPECT_EQ(JournalBytes(), journal) << c.name << ": the record is kept";
        EXPECT_EQ(ReadAll(), snapshot) << c.name << ": nothing was written";
    }
}

// A header whose length matches a (sparse) 8 GiB file: refused before anything is allocated.
TEST_F(FrozenFileTest, AHugeJournalLengthIsRefusedBeforeAnythingIsAllocated) {
    TestJournalHeader h{};
    h.magic = 0x334A5246;
    h.kind = 1;
    h.count = 1;
    h.total_rows = rows;
    h.row_length = ROW_LENGTH;
    h.length = uint64_t{1} << 33;
    {
        std::ofstream out(JournalFile(), std::ios::binary | std::ios::trunc);
        out.write(reinterpret_cast<const char *>(&h), sizeof h);
    }
    fs::resize_file(JournalFile(), sizeof h + h.length);
    const RecoveryResult result = RestartWithoutCheck();
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(map->failed());
    EXPECT_EQ(fs::file_size(JournalFile()), sizeof h + h.length) << "kept";
    EXPECT_EQ(ReadAll(), snapshot);
}

// ---- I1: a record that was never redone is never overwritten ----

TEST_F(FrozenFileTest, ALiveJournalRecordIsNeverOverwrittenByTheNextOperation) {
    ASSERT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen);
    SetStepHookForTests([&](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    const std::string journal = JournalBytes();
    // The year was not recovered (as if start-up had skipped it): both operations find the record and stop the file instead of truncating it.
    EXPECT_EQ(FreezeBlock(fd, *map, 3), FreezeResult::kError);
    EXPECT_EQ(JournalBytes(), journal);
    EXPECT_TRUE(map->failed()) << "writers must not be admitted while a live record exists";
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_FALSE(map->IsFrozen(3));
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(ReadAllRaw(), snapshot);

    // The same for a thaw, and for a journal that cannot be read.
    for (const bool read_error : {false, true}) {
        FreshFile();
        ASSERT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen);
        SetStepHookForTests([&](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
        EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
        SetStepHookForTests({});
        const std::string live = JournalBytes();
        if (read_error) SetFaultHookForTests([](FaultPoint p) { return p == FaultPoint::kJournalRead; });
        EXPECT_FALSE(ThawBlock(fd, *map, 4)) << "read error " << read_error;
        SetFaultHookForTests({});
        EXPECT_EQ(JournalBytes(), live);
        EXPECT_TRUE(map->failed());
        EXPECT_TRUE(map->IsFrozen(4));
        Restart();
        EXPECT_EQ(ReadAllRaw(), snapshot);
    }
}

TEST_F(FrozenFileTest, ATornLeftoverIsReplacedAndAFailedRecordWriteLeavesNoLeftover) {
    SetStepHookForTests([&](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    fs::resize_file(JournalFile(), fs::file_size(JournalFile()) / 2);
    EXPECT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen) << "a torn record is not live: it is replaced";
    EXPECT_FALSE(map->failed());
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);

    SetFaultHookForTests([](FaultPoint p) { return p == FaultPoint::kJournalWrite; });
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kError);
    SetFaultHookForTests({});
    EXPECT_FALSE(map->failed()) << "nothing whole was written: an ordinary error";
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_EQ(fs::file_size(JournalFile()), 0u) << "the half-written record was truncated back";
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    Restart();
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

// A torn leftover LONGER than the next record: unless it is truncated first, the new record ends inside the leftover, the file is longer than the
// record says, and the start-up reader takes the (whole, durable) new record for a torn one and discards it. The data writes are torn so only the
// redo can bring the rows back.
TEST_F(FrozenFileTest, ATornLeftoverLongerThanTheNextRecordDoesNotHideIt) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t offset = g.ByteOffset(1);
    const std::string raw = snapshot.substr(static_cast<size_t>(offset), static_cast<size_t>(g.ByteLength(1)));
    const auto plant_leftover = [&] {
        std::ofstream out(JournalFile(), std::ios::binary | std::ios::trunc);
        const std::string garbage(static_cast<size_t>(g.ByteLength(1) * 2), 'q');   // longer than any record of this file
        out.write(garbage.data(), static_cast<std::streamsize>(garbage.size()));
    };

    // Freeze: the image write is torn after the first half.
    plant_leftover();
    SetStepHookForTests([&](Step step) { if (step == Step::kDataWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    BlockHeader header;
    ASSERT_EQ(pread(fd, &header, sizeof header, static_cast<off_t>(offset)), static_cast<ssize_t>(sizeof header));
    const size_t half = (BLOCK_HEADER_BYTES + header.compressed_length) / 2;
    ASSERT_EQ(pwrite(fd, raw.data() + half, raw.size() - half, static_cast<off_t>(offset + half)), static_cast<ssize_t>(raw.size() - half));
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot) << "the freeze record was redone";

    // Thaw: only the first half of the raw rows reached the disk.
    plant_leftover();
    SetStepHookForTests([&](Step step) { if (step == Step::kDataWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)ThawBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    const uint64_t page_half = (offset + raw.size() / 2 + 4095) / 4096 * 4096;
    ASSERT_EQ(fallocate64(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, static_cast<off64_t>(page_half), static_cast<off64_t>(offset + raw.size() - page_half)), 0);
    Restart();
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot) << "the thaw record was redone";
}

TEST_F(FrozenFileTest, AReadOnlyDescriptorIsRefusedBeforeTheJournal) {
    ASSERT_EQ(FreezeBlock(fd, *map, 4), FreezeResult::kFrozen);
    const int ro = open(path.c_str(), O_RDONLY);
    ASSERT_GE(ro, 0);
    EXPECT_EQ(FreezeBlock(ro, *map, 1), FreezeResult::kError);
    EXPECT_FALSE(ThawBlock(ro, *map, 4));
    close(ro);
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

// ---- I3 ----

// The operation crashes at step X, then the recovery itself crashes at step Y; a third, clean start must still end with the same rows.
TEST_F(FrozenFileTest, ACrashDuringRecoveryOfACrashedOperationIsRecoveredAtTheNextStart) {
    for (const bool thaw : {false, true}) {
        const std::vector<Step> op_steps = thaw ? std::vector<Step>{Step::kJournalWritten, Step::kDataWritten, Step::kDataSynced, Step::kMapSaved}
                                                : std::vector<Step>{Step::kJournalWritten, Step::kDataWritten, Step::kHolePunched, Step::kDataSynced, Step::kMapSaved};
        const std::vector<Step> redo_steps = thaw ? std::vector<Step>{Step::kDataWritten, Step::kMapSaved}
                                                  : std::vector<Step>{Step::kDataWritten, Step::kHolePunched, Step::kMapSaved};
        for (const Step x : op_steps) {
            for (const Step y : redo_steps) {
                FreshFile();
                if (thaw) { ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen); }
                SetStepHookForTests([x](Step step) { if (step == x) throw CrashInjected{}; });
                if (thaw) { EXPECT_THROW((void)ThawBlock(fd, *map, 1), CrashInjected); }
                else { EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected); }
                SetStepHookForTests([y](Step step) { if (step == y) throw CrashInjected{}; });
                EXPECT_THROW((void)RestartWithoutCheck(), CrashInjected) << "thaw " << thaw << " x " << static_cast<int>(x) << " y " << static_cast<int>(y);
                SetStepHookForTests({});
                Restart();
                EXPECT_EQ(ReadAllRaw(), snapshot) << "thaw " << thaw << " x " << static_cast<int>(x) << " y " << static_cast<int>(y);
                EXPECT_EQ(map->IsFrozen(1), !thaw) << "thaw " << thaw << " x " << static_cast<int>(x) << " y " << static_cast<int>(y);
            }
        }
    }
}

TEST_F(FrozenFileTest, ARedoThatFailsKeepsTheJournalAndNeverShowsHalfThawedBytesAsRows) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    // Crashed after its removal of the .frz, so the start-up rebuild sees raw rows and registers it raw. Only the recovery
    // itself can mark it frozen when its redo fails part-way.
    SetStepHookForTests([&](Step step) { if (step == Step::kMapSaved) throw CrashInjected{}; });
    EXPECT_THROW((void)ThawBlock(fd, *map, 1), CrashInjected);
    SetStepHookForTests({});
    ASSERT_FALSE(FreezeMap::FrzExists(path));
    const std::string journal = JournalBytes();
    SetFaultHookForTests([](FaultPoint p) { return p == FaultPoint::kDataWrite; });
    const RecoveryResult result = RestartWithoutCheck();
    SetFaultHookForTests({});
    EXPECT_FALSE(result.ok);
    EXPECT_TRUE(map->failed());
    EXPECT_TRUE(map->IsFrozen(1)) << "the rebuild saw raw rows, but a half-applied thaw is registered frozen: its bytes are never read as rows";
    EXPECT_EQ(JournalBytes(), journal);
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    Restart();
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

// Undo after real damage: the image is in the file (the punch failed), or the first half of a thaw's rows is (and its zero pages were punched over
// the image's header). The block's first rows are zeros so the undo's own zero-page handling is exercised.
TEST_F(FrozenFileTest, BothUndosRepairABlockTheFailedWriteAlreadyChanged) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const std::string zeros(10 * ROW_LENGTH, '\0');
    ASSERT_EQ(pwrite(fd, zeros.data(), zeros.size(), static_cast<off_t>(g.ByteOffset(1))), static_cast<ssize_t>(zeros.size()));
    ASSERT_EQ(fdatasync(fd), 0);
    snapshot = ReadAll();

    SetFaultHookForTests([](FaultPoint p) { return p == FaultPoint::kPunch; });
    EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kError);
    SetFaultHookForTests({});
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_EQ(ReadAll(), snapshot) << "the image over the zero rows was replaced by them again";

    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    SetFaultHookForTests([](FaultPoint p) { return p == FaultPoint::kPartialWrite; });
    EXPECT_FALSE(ThawBlock(fd, *map, 1));
    SetFaultHookForTests({});
    EXPECT_FALSE(map->failed());
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_EQ(ReadAllRaw(), snapshot) << "the image is back and decodes";
    Restart();
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

namespace {
// The 4 KiB pages of [begin, end) that hold data, as SEEK_DATA / SEEK_HOLE report them after an fdatasync.
std::set<uint64_t> DataPages(int file, uint64_t begin, uint64_t end) {
    EXPECT_EQ(fdatasync(file), 0);
    std::set<uint64_t> pages;
    off_t pos = static_cast<off_t>(begin);
    while (pos < static_cast<off_t>(end)) {
        const off_t data = lseek(file, pos, SEEK_DATA);
        if (data < 0 || data >= static_cast<off_t>(end)) break;
        const off_t hole = std::min<off_t>(lseek(file, data, SEEK_HOLE), static_cast<off_t>(end));
        for (uint64_t p = static_cast<uint64_t>(data) / 4096; p * 4096 < static_cast<uint64_t>(hole); ++p) pages.insert(p);
        pos = hole;
    }
    return pages;
}
}  // namespace

// I-1: an undo runs after a write failed, typically with the disk full, so it must not need a page that was a hole when it started: every page
// it writes was allocated by then, and the pages that were holes before the operation are holes again after it. Block 1's first half is holes and
// its second half holds rows random enough that the image spans several pages, all over holes.
TEST_F(FrozenFileTest, AnUndoAllocatesNoPageAndLeavesTheBlockAsSparseAsBefore) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t offset = g.ByteOffset(1), end = offset + g.ByteLength(1), half = g.RowCount(1) / 2;
    const auto prepare = [&] {
        std::mt19937 gen(11);
        for (uint64_t r = g.FirstRow(1) + half; r < g.FirstRow(1) + g.RowCount(1); ++r) {
            std::string row(ROW_LENGTH, '\0');
            row[0] = 1;
            for (size_t c = 8; c < 400; ++c) row[c] = static_cast<char>(gen());
            ASSERT_EQ(pwrite(fd, row.data(), row.size(), static_cast<off_t>(r * ROW_LENGTH)), static_cast<ssize_t>(row.size()));
        }
        ASSERT_EQ(fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, static_cast<off_t>(offset), static_cast<off_t>(half * ROW_LENGTH)), 0);
        snapshot = ReadAll();
    };
    std::set<uint64_t> at_undo;
    const auto fail_at = [&](FaultPoint failing) {
        SetFaultHookForTests([&, failing](FaultPoint p) {
            if (p == FaultPoint::kRestoreWrite) at_undo = DataPages(fd, offset, end);
            return p == failing;
        });
    };
    const auto expect_no_new_page = [&](const std::set<uint64_t> &before, const char *what) {
        const std::set<uint64_t> after = DataPages(fd, offset, end);
        ASSERT_FALSE(at_undo.empty()) << what << ": the undo ran";
        for (const uint64_t p : after) EXPECT_TRUE(at_undo.contains(p)) << what << ": page " << p << " was a hole when the undo started";
        EXPECT_EQ(after, before) << what << ": as sparse as before the operation";
        EXPECT_FALSE(map->failed()) << what;
        EXPECT_EQ(fs::file_size(JournalFile()), 0u) << what;
        EXPECT_EQ(ReadAllRaw(), snapshot) << what;
    };

    // Thaw: the first half of the rows reaches the file, then the write fails.
    prepare();
    std::set<uint64_t> before = DataPages(fd, offset, end);
    if (before.size() == (end + 4095) / 4096 - offset / 4096) {
        GTEST_SKIP() << "this filesystem reports a punched range as data (SEEK_DATA), so allocation cannot be observed";
    }
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const uint64_t image_end = offset + map->FrozenLength(1);
    ASSERT_GE(image_end - offset, 6u * 4096) << "the image spans whole pages that are zeros in the raw rows, also past its first half";
    const std::set<uint64_t> frozen = DataPages(fd, offset, end);
    fail_at(FaultPoint::kPartialWrite);
    EXPECT_FALSE(ThawBlock(fd, *map, 1));
    SetFaultHookForTests({});
    EXPECT_TRUE(map->IsFrozen(1));
    expect_no_new_page(frozen, "thaw");
    ASSERT_TRUE(ThawBlock(fd, *map, 1));
    EXPECT_EQ(DataPages(fd, offset, end), before) << "a thaw leaves the zero pages of the image's span as holes";

    // Freeze: the image write stops half-way, or the image is written and its hole punch fails.
    for (const FaultPoint point : {FaultPoint::kPartialWrite, FaultPoint::kPunch}) {
        FreshFile();
        prepare();
        before = DataPages(fd, offset, end);
        at_undo.clear();
        fail_at(point);
        EXPECT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kError);
        SetFaultHookForTests({});
        EXPECT_FALSE(map->IsFrozen(1));
        expect_no_new_page(before, point == FaultPoint::kPunch ? "freeze, punch failed" : "freeze, image write cut short");
        EXPECT_EQ(ReadAll(), snapshot);
    }
}


// ---- readers ----

TEST_F(FrozenFileTest, PreadRawReadsAnyRangeAcrossFrozenAndRawBlocksLikePread) {
    for (const uint64_t b : {1ull, 2ull, 5ull}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    std::mt19937 gen(9);
    for (int i = 0; i < 400; ++i) {
        const uint64_t offset = gen() % (snapshot.size() - 1);
        const size_t length = 1 + gen() % std::min<uint64_t>(snapshot.size() - offset, 900 * 1024);
        std::string got(length, '\x7f');
        const ssize_t n = PreadRaw(fd, *map, got.data(), length, static_cast<off_t>(offset));
        ASSERT_EQ(n, static_cast<ssize_t>(length)) << "offset " << offset << " length " << length;
        EXPECT_EQ(got, snapshot.substr(offset, length)) << "offset " << offset << " length " << length;
    }
}

// M8: the last block of the file is frozen, so a read across the end of the file goes through the frozen-aware path (not the plain pread of a range
// with nothing frozen).
TEST_F(FrozenFileTest, PreadRawStopsAtTheEndOfTheFileLikePread) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t last = g.BlockCountForRows(rows) - 1;
    ASSERT_TRUE(g.Freezable(last, rows));
    for (uint64_t r = g.FirstRow(last); r < rows; ++r) WriteLiveRow(fd, ROW_LENGTH, r);
    snapshot = ReadAll();
    ASSERT_EQ(FreezeBlock(fd, *map, last), FreezeResult::kFrozen);
    for (const uint64_t start : {snapshot.size() - 500, g.ByteOffset(last) + 10, g.ByteOffset(last) - 3000}) {
        std::string got(snapshot.size() - start + 1500, '\x7f');
        const ssize_t n = PreadRaw(fd, *map, got.data(), got.size(), static_cast<off_t>(start));
        ASSERT_EQ(n, static_cast<ssize_t>(snapshot.size() - start)) << "start " << start;
        EXPECT_EQ(got.substr(0, static_cast<size_t>(n)), snapshot.substr(start)) << "start " << start;
    }
}

TEST_F(FrozenFileTest, MaterializeRowsEqualsTheRawRowsOfAnyRange) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    const char *base = static_cast<const char *>(mapped);
    for (const uint64_t b : {0ull, 3ull, 4ull}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    std::vector<char> buffer;
    std::mt19937 gen(4);
    for (int i = 0; i < 300; ++i) {
        const uint64_t first = gen() % (rows - 1);
        const uint64_t count = 1 + gen() % std::min<uint64_t>(rows - first, 3000);
        const char *got = MaterializeRows(*map, base, first, count, buffer);
        EXPECT_EQ(std::string(got, count * ROW_LENGTH), snapshot.substr(first * ROW_LENGTH, count * ROW_LENGTH)) << "rows " << first << "+" << count;
    }
    for (const uint64_t b : {0ull, 3ull, 4ull}) ASSERT_TRUE(ThawBlock(fd, *map, b));
    munmap(mapped, snapshot.size());
}

// The rows land at dst and nowhere else, and exactly the frozen blocks the range touches are decoded (a raw block the range touches costs nothing).
TEST_F(FrozenFileTest, MaterializeRowsIntoWritesAtDstAndCountsTheFrozenBlocksItDecodes) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    for (const uint64_t b : Blocks{2, 3, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    const uint64_t first = g.FirstRow(2) + 5;                 // cut inside frozen block 2
    const uint64_t count = g.FirstRow(4) + 3 - first;         // through frozen block 3, into raw block 4
    const size_t bytes = static_cast<size_t>(count * ROW_LENGTH);
    std::string out(bytes + 64, '\x7f');
    const uint64_t before = MaterializedBlocksForTests();
    const char *got = MaterializeRowsInto(*map, static_cast<const char *>(mapped), first, count, out.data());
    EXPECT_EQ(got, out.data());
    EXPECT_EQ(MaterializedBlocksForTests() - before, 2u) << "blocks 2 and 3 are frozen, block 4 is raw";
    EXPECT_EQ(out.substr(0, bytes), snapshot.substr(first * ROW_LENGTH, bytes));
    EXPECT_EQ(out.substr(bytes), std::string(64, '\x7f')) << "nothing is written past the range";
    munmap(mapped, snapshot.size());
}

// PreadRaw decodes a columns block only up to the request's last row: any byte range, in a block or across two, reads as the raw bytes.
TEST_F(FrozenFileTest, PreadRawOfAnyRangeThroughColumnsBlocksEqualsTheRawBytes) {
    ColumnLayout columns;
    for (uint16_t at = 8; at + 8 <= ROW_LENGTH; at += 8) columns.typed.push_back({at, 8, false});
    Options options;
    options.methods = MethodBit(Method::kColumns);
    options.columns = &columns;
    for (const uint64_t b : Blocks{0, 2, 3}) ASSERT_EQ(FreezeBlock(fd, *map, b, options), FreezeResult::kFrozen);
    std::mt19937 gen(9);
    for (int i = 0; i < 400; ++i) {
        const uint64_t length = i % 4 == 0 ? 1 + gen() % 64 : 1 + gen() % 20000;
        const uint64_t offset = gen() % (snapshot.size() - length);
        std::string got(length, '\x7f');
        ASSERT_EQ(PreadRaw(fd, *map, got.data(), got.size(), static_cast<off_t>(offset)), static_cast<ssize_t>(length)) << "offset " << offset << " length " << length;
        ASSERT_EQ(got, snapshot.substr(offset, length)) << "offset " << offset << " length " << length;
    }
    for (const uint64_t b : Blocks{0, 2, 3}) ASSERT_TRUE(ThawBlock(fd, *map, b));
}
// A range that ends inside a columns block decodes only the rows up to its end; the scratch is poisoned, so a row read past the limit would show.
TEST_F(FrozenFileTest, ARangeEndingInsideAColumnsBlockReadsTheSameRowsAsTheWholeBlock) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    ColumnLayout columns;
    for (uint16_t at = 8; at + 8 <= ROW_LENGTH; at += 8) columns.typed.push_back({at, 8, false});
    Options options;
    options.methods = MethodBit(Method::kColumns);
    options.columns = &columns;
    for (const uint64_t b : Blocks{2, 3}) ASSERT_EQ(FreezeBlock(fd, *map, b, options), FreezeResult::kFrozen);
    ASSERT_TRUE(map->IsFrozen(2) && map->IsFrozen(3));
    const uint64_t first_of_2 = g.FirstRow(2), rows_of_2 = g.RowCount(2);
    const std::vector<std::pair<uint64_t, uint64_t>> ranges = {
        {first_of_2, 1},                                     // the first row of the block: one row decoded
        {first_of_2 + 7, 1},                                 // a row in the front
        {first_of_2 + rows_of_2 / 2, 3},                     // a row in the middle
        {first_of_2 + rows_of_2 - 1, 1},                     // the last row
        {first_of_2 + 5, rows_of_2 - 5 + 4},                 // from inside block 2 into block 3's first rows
        {first_of_2 + rows_of_2 - 2, 2 + g.RowCount(3) / 3}, // the end of block 2, the front third of block 3
    };
    for (const auto &[first, count] : ranges) {
        const size_t bytes = static_cast<size_t>(count * ROW_LENGTH);
        std::string out(bytes, '\x7f');
        (void)MaterializeRowsInto(*map, static_cast<const char *>(mapped), first, count, out.data(), nullptr, true);
        EXPECT_EQ(out, snapshot.substr(first * ROW_LENGTH, bytes)) << "rows " << first << "+" << count;
    }
    for (const uint64_t b : Blocks{2, 3}) ASSERT_TRUE(ThawBlock(fd, *map, b));
    munmap(mapped, snapshot.size());
}
// F1 and F4: a damaged image reads as zeros (absent) and its neighbours as their rows; an image length from disk that points far past the block (and
// the mapping) is refused before the decoder reads anything.
TEST_F(FrozenFileTest, MaterializeRowsReadsADamagedOrHostileBlockAsAbsent) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    ASSERT_EQ(FreezeBlock(fd, *map, 3), FreezeResult::kFrozen);
    const char flip = '\x55';
    ASSERT_EQ(pwrite(fd, &flip, 1, static_cast<off_t>(g.ByteOffset(3) + BLOCK_HEADER_BYTES + 10)), 1);   // payload byte: the CRC fails
    const uint64_t last = g.BlockCountForRows(rows) - 1;
    BlockHeader hostile{};
    hostile.magic = BLOCK_MAGIC;
    hostile.version = BLOCK_VERSION;
    hostile.codec = static_cast<uint8_t>(Method::kZstdRows);
    hostile.raw_length = static_cast<uint32_t>(g.ByteLength(last));
    hostile.compressed_length = 0x7fff0000u;
    ASSERT_EQ(pwrite(fd, &hostile, sizeof hostile, static_cast<off_t>(g.ByteOffset(last))), static_cast<ssize_t>(sizeof hostile));
    {
        std::lock_guard op(map->op_mutex());
        map->SetFrozen(last, static_cast<uint32_t>(BLOCK_HEADER_BYTES) + hostile.compressed_length, 1);
    }
    std::string expected = snapshot;
    for (const uint64_t b : {uint64_t{3}, last}) std::memset(expected.data() + g.ByteOffset(b), 0, g.ByteLength(b));
    {
        const uint64_t before = DamagedBlockReads();
        std::string raw;
        EXPECT_EQ(ReadBlock(fd, *map, last, raw), BlockRead::kDamaged) << "an image length past the block is damage, found before any read";
        EXPECT_EQ(DamagedBlockReads(), before + 1) << "I3: the length check counts";
    }
    std::vector<char> buffer;
    const char *got = MaterializeRows(*map, static_cast<const char *>(mapped), 0, rows, buffer);
    EXPECT_EQ(std::string(got, rows * ROW_LENGTH), expected);
    got = MaterializeRows(*map, static_cast<const char *>(mapped), g.FirstRow(3) + 7, 20, buffer);
    EXPECT_EQ(std::string(got, 20 * ROW_LENGTH), std::string(20 * ROW_LENGTH, '\0')) << "a range cut inside the damaged block";
    munmap(mapped, snapshot.size());
}

// D1: a failed file may hold an image in a block its map lists raw (start-up could not read the journal of an interrupted freeze). Every reader reads
// that block as absent, never its image bytes as rows; the other blocks read as their rows.
TEST_F(FrozenFileTest, AFailedFileReadsAnImageInARawListedBlockAsAbsent) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    std::string image(static_cast<size_t>(map->FrozenLength(2)), '\0');
    ASSERT_EQ(pread(fd, image.data(), image.size(), static_cast<off_t>(g.ByteOffset(2))), static_cast<ssize_t>(image.size()));
    ASSERT_EQ(pwrite(fd, image.data(), image.size(), static_cast<off_t>(g.ByteOffset(6))), static_cast<ssize_t>(image.size()));   // stray image
    {
        std::lock_guard op(map->op_mutex());
        ASSERT_TRUE(map->MarkFailed());
    }
    std::string expected = snapshot;
    std::memset(expected.data() + g.ByteOffset(6), 0, g.ByteLength(6));

    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    std::string seen;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0,
        [&](const char *rows_base, unsigned long long n, unsigned long long) {
            seen.append(rows_base, n * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(seen, expected) << "ScanUnderReadLock";
    munmap(mapped, snapshot.size());

    std::string got(snapshot.size(), '\x7f');
    ASSERT_EQ(PreadRaw(fd, *map, got.data(), got.size(), 0), static_cast<ssize_t>(got.size()));
    EXPECT_EQ(got, expected) << "PreadRaw";

    std::vector<uint64_t> visited;
    EXPECT_FALSE(ForEachDataRowFrozen(path, fd, rows, ROW_LENGTH, [&](uint64_t row, const char *ptr) {
        if (ptr[0] != 0) visited.push_back(row);
        EXPECT_EQ(std::string(ptr, ROW_LENGTH), expected.substr(row * ROW_LENGTH, ROW_LENGTH)) << "row " << row;
    })) << "the absent block makes the walk incomplete";
    for (const uint64_t row : visited) EXPECT_NE(g.BlockOfRow(row), 6u);
}

TEST_F(FrozenFileTest, ForEachDataRowFrozenVisitsEveryLiveRowOnceInOrderWhetherFrozenOrNot) {
    const auto expected_rows = [&](uint64_t first, uint64_t end) {
        std::vector<uint64_t> list;
        for (uint64_t r = first; r < end; ++r) {
            if (snapshot[r * ROW_LENGTH] != 0) list.push_back(r);
        }
        return list;
    };
    for (const uint64_t b : Blocks{1, 2, ZONE1 - 1, ZONE1 + 1, 2 * ZONE1 - 2}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    for (const auto &[first, end] : {std::pair<uint64_t, uint64_t>{0, rows}, {17, rows}, {0, rows / 2}, {rows / 3 + 5, filled + 9}}) {
        std::vector<uint64_t> seen;
        EXPECT_TRUE(ForEachDataRowFrozen(path, fd, end, ROW_LENGTH, [&](uint64_t row, const char *ptr) {
            if (ptr[0] != 0) seen.push_back(row);
            EXPECT_EQ(std::string(ptr, ROW_LENGTH), snapshot.substr(row * ROW_LENGTH, ROW_LENGTH));
        }, first));
        EXPECT_EQ(seen, expected_rows(first, end)) << "[" << first << ", " << end << ")";
    }
}

TEST_F(FrozenFileTest, ScanUnderReadLockHandsTheKernelRawRowsWhateverIsFrozen) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    for (const uint64_t b : Blocks{0, 2, 3, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    std::string seen;
    const uint64_t first_row = 11, count = rows - 40;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, first_row * ROW_LENGTH, count * ROW_LENGTH, ROW_LENGTH, first_row,
        [&](const char *rows_base, unsigned long long n, unsigned long long row_offset) {
            EXPECT_EQ(row_offset * ROW_LENGTH, seen.size()) << "the calls are in order and cover the region once";
            seen.append(rows_base, n * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(seen, snapshot.substr(first_row * ROW_LENGTH, count * ROW_LENGTH));
    munmap(mapped, snapshot.size());
}

// A lazy body that asks for nothing decodes nothing and advises nothing; one that asks for a zone-map block decodes only that block's frozen blocks.
TEST_F(FrozenFileTest, ALazyBodyDecodesAndAdvisesOnlyWhatItAsksFor) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    uint64_t zone1_frozen = 0;
    for (uint64_t b = 0; b < 2 * ZONE1; ++b) {   // zone-map blocks 0 and 1; a block of only holes is not frozen (see SetUp)
        if (g.FirstRow(b) >= filled) continue;
        ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
        zone1_frozen += b >= ZONE1;
    }
    xstore::scanlock::Config config;
    config.chunk_bytes = 2 * g.rows_per_zone_block * ROW_LENGTH;   // chunk 0 = zones 0 and 1, chunk 1 = zone 2
    xstore::scanlock::Set(config);
    const auto scan = [&](auto &&body) {
        xstore::scanlock::ScanUnderReadLock(path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0, body, [] {});
    };
    uint64_t decoded = MaterializedBlocksForTests(), advised = xstore::scanlock::AdvisedBytesForTests();
    scan([&](xstore::scanlock::ChunkRows &, unsigned long long, unsigned long long) { return true; });
    EXPECT_EQ(MaterializedBlocksForTests(), decoded) << "nothing asked, nothing decoded";
    EXPECT_EQ(xstore::scanlock::AdvisedBytesForTests(), advised) << "nothing asked, nothing advised";

    std::string got;
    decoded = MaterializedBlocksForTests();
    scan([&](xstore::scanlock::ChunkRows &chunk, unsigned long long n, unsigned long long row_offset) {
        if (row_offset == 0) got.assign(chunk.Rows(g.rows_per_zone_block, g.rows_per_zone_block), g.rows_per_zone_block * ROW_LENGTH);   // zone 1 only
        (void)n;
        return true;
    });
    EXPECT_EQ(got, snapshot.substr(g.rows_per_zone_block * ROW_LENGTH, g.rows_per_zone_block * ROW_LENGTH));
    EXPECT_EQ(MaterializedBlocksForTests() - decoded, zone1_frozen) << "zone 1 holds the frozen blocks with data, zone 0 was not asked for";
    munmap(mapped, snapshot.size());
}

// Two requests inside one zone-map block each return their own correct rows, and the first pointer stays valid after the second request.
TEST_F(FrozenFileTest, TwoRequestsInOneChunkBothReturnTheirRowsAndTheFirstStaysValid) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    for (const uint64_t b : {0ull, 1ull}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);   // the 100 rows are all in block 0 (about 186 rows per block)
    std::string first_copy, second_copy;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, 100 * ROW_LENGTH, ROW_LENGTH, 0,
        [&](xstore::scanlock::ChunkRows &chunk, unsigned long long, unsigned long long) {
            const char *a = chunk.Rows(10, 20);
            const char *b = chunk.Rows(60, 30);
            first_copy.assign(a, 20 * ROW_LENGTH);    // read after the second request
            second_copy.assign(b, 30 * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(first_copy, snapshot.substr(10 * ROW_LENGTH, 20 * ROW_LENGTH));
    EXPECT_EQ(second_copy, snapshot.substr(60 * ROW_LENGTH, 30 * ROW_LENGTH));
    munmap(mapped, snapshot.size());
}

// A request with no frozen block in it is the mapping itself, even when another part of the chunk is frozen.
TEST_F(FrozenFileTest, ARequestWithNoFrozenBlockIsTheMappingEvenInAChunkThatHoldsOne) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    ASSERT_EQ(FreezeBlock(fd, *map, ZONE1 + 1), FreezeResult::kFrozen);   // zone 1
    xstore::scanlock::Config config;
    config.chunk_bytes = 3 * g.rows_per_zone_block * ROW_LENGTH;   // the whole file is one chunk
    xstore::scanlock::Set(config);
    const char *zone0 = nullptr, *zone1 = nullptr;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0,
        [&](xstore::scanlock::ChunkRows &chunk, unsigned long long, unsigned long long) {
            zone0 = chunk.Rows(0, g.rows_per_zone_block);
            zone1 = chunk.Rows(g.rows_per_zone_block, g.rows_per_zone_block);
            return true;
        },
        [] {});
    EXPECT_EQ(zone0, static_cast<const char *>(mapped));
    EXPECT_NE(zone1, static_cast<const char *>(mapped) + g.rows_per_zone_block * ROW_LENGTH);
    munmap(mapped, snapshot.size());
}

// The poison hook fills the decode buffer with 0xA5 before the first request of a chunk, so a kernel that reads rows it did not ask for gets garbage, not
// zeros or the previous chunk's rows. Asked rows are still right.
TEST_F(FrozenFileTest, PoisonedUnrequestedRowsDoNotDisturbTheRequestedOnes) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    ASSERT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kFrozen);   // holds the 100 rows of the region
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(true);
    std::string asked;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, 100 * ROW_LENGTH, ROW_LENGTH, 0,
        [&](xstore::scanlock::ChunkRows &chunk, unsigned long long, unsigned long long) {
            asked.assign(chunk.Rows(0, 50), 50 * ROW_LENGTH);
            return true;
        },
        [] {});
    xstore::scanlock::SetPoisonUnrequestedRowsForTests(false);
    EXPECT_EQ(asked, snapshot.substr(0, 50 * ROW_LENGTH));
    munmap(mapped, snapshot.size());
}

// The layout refusal (F6) is made for the chunk, not for the first request: a lazy body that asks for nothing still gets the refusal.
TEST_F(FrozenFileTest, ALazyBodyThatAsksForNothingStillGetsTheLayoutRefusal) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    ASSERT_EQ(FreezeBlock(fd, *map, 3), FreezeResult::kFrozen);
    constexpr uint16_t NARROW = 1000;   // not the map's row length
    EXPECT_THROW(xstore::scanlock::ScanUnderReadLock(
                     path, mapped, 0, 10 * NARROW, NARROW, 0,
                     [&](xstore::scanlock::ChunkRows &, unsigned long long, unsigned long long) { return true; }, [] {}),
                 std::runtime_error);
    munmap(mapped, snapshot.size());
}

// A chunk with nothing frozen in it is the mapping itself (no copy), also while another chunk of the same scan is frozen.
TEST_F(FrozenFileTest, ScanUnderReadLockCopiesNoChunkThatHoldsNoFrozenBlock) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    xstore::scanlock::Config config;
    config.chunk_bytes = g.rows_per_zone_block * ROW_LENGTH;   // one zone-map block per chunk
    xstore::scanlock::Set(config);
    ASSERT_EQ(FreezeBlock(fd, *map, ZONE1 + 1), FreezeResult::kFrozen);   // zone 1 = chunk 1
    std::vector<bool> copied;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0,
        [&](const char *rows_base, unsigned long long, unsigned long long row_offset) {
            copied.push_back(rows_base != static_cast<const char *>(mapped) + row_offset * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(copied, (std::vector<bool>{false, true, false}));
    munmap(mapped, snapshot.size());
}

// The decoded rows belong to the scan, not to the thread: a body that runs another scan of a frozen region on the same thread does not overwrite
// the rows it was handed.
TEST_F(FrozenFileTest, AScanInsideAScanBodyDoesNotOverwriteTheOuterRows) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    for (const uint64_t b : Blocks{0, 1, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    const uint64_t inner_first = Geometry::For(ROW_LENGTH).rows_per_zone_block;   // zone 1
    std::string seen;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, 100 * ROW_LENGTH, ROW_LENGTH, 0,
        [&](const char *rows_base, unsigned long long n, unsigned long long) {
            xstore::scanlock::ScanUnderReadLock(
                path, mapped, inner_first * ROW_LENGTH, 100 * ROW_LENGTH, ROW_LENGTH, inner_first,
                [&](const char *, unsigned long long, unsigned long long) { return true; }, [] {});
            seen.append(rows_base, n * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(seen, snapshot.substr(0, 100 * ROW_LENGTH));
    munmap(mapped, snapshot.size());
}

// The map is looked up under each chunk's lock: a block frozen while the scan is under way (after the first chunk, by the chunk hook, which runs with no
// lock held) must still be decoded for the chunk that holds it.
TEST_F(FrozenFileTest, AFreezeThatStartsMidScanIsSeenByTheLaterChunks) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    xstore::scanlock::Config config;
    config.chunk_bytes = g.rows_per_zone_block * ROW_LENGTH;   // one zone-map block per chunk
    xstore::scanlock::Set(config);
    ASSERT_FALSE(FreezeRegistry::Any()) << "the scan starts with nothing frozen";
    xstore::scanlock::SetChunkHookForTests([&](uint64_t chunk_number) {
        if (chunk_number == 0) {
            for (const uint64_t b : Blocks{ZONE1 + 1, ZONE1 + 2, ZONE1 + 3}) EXPECT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);   // blocks of zone 1 = chunk 1
        }
    });
    std::string seen;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0,
        [&](const char *rows_base, unsigned long long n, unsigned long long) {
            seen.append(rows_base, n * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(seen, snapshot);
    EXPECT_TRUE(map->IsFrozen(ZONE1 + 2));
    munmap(mapped, snapshot.size());
}

// Chunking off (chunk_bytes 0): a region with nothing frozen is one call on the mapping as before; with a frozen block it is read in slices of decoded
// rows (the mapping holds an image there, so equal rows prove the decode).
TEST_F(FrozenFileTest, AScanWithChunkingOffIsOneCallUnlessSomethingIsFrozen) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    xstore::scanlock::Config config;
    config.chunk_bytes = 0;
    xstore::scanlock::Set(config);
    const auto scan = [&](bool expect_mapping) {
        int calls = 0;
        std::string seen;
        xstore::scanlock::ScanUnderReadLock(
            path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0,
            [&](const char *rows_base, unsigned long long n, unsigned long long row_offset) {
                ++calls;
                EXPECT_EQ(rows_base == static_cast<const char *>(mapped) + row_offset * ROW_LENGTH, expect_mapping);
                seen.append(rows_base, n * ROW_LENGTH);
                return true;
            },
            [] {});
        EXPECT_EQ(seen, snapshot);
        return calls;
    };
    EXPECT_EQ(scan(true), 1);
    ASSERT_EQ(FreezeBlock(fd, *map, 3), FreezeResult::kFrozen);
    (void)scan(false);
    munmap(mapped, snapshot.size());
}


// I2/I3: a damaged block reads as absent through every reader (counted), and a read over it still succeeds; it is never thawed: the image is the
// only copy of its rows.
TEST_F(FrozenFileTest, ADamagedBlockReadsAsAbsentEverywhereAndIsNeverThawed) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    ASSERT_EQ(FreezeBlock(fd, *map, 3), FreezeResult::kFrozen);
    const char flip = '\x55';
    ASSERT_EQ(pwrite(fd, &flip, 1, static_cast<off_t>(g.ByteOffset(3) + BLOCK_HEADER_BYTES + 10)), 1);
    const std::string file_before = ReadAll();
    std::string expected = snapshot;
    std::memset(expected.data() + g.ByteOffset(3), 0, g.ByteLength(3));
    const uint64_t damaged_before = DamagedBlockReads();

    std::string got(snapshot.size(), '\x7f');
    ASSERT_EQ(PreadRaw(fd, *map, got.data(), got.size(), 0), static_cast<ssize_t>(got.size())) << "absent rows are read, not an error";
    EXPECT_EQ(got, expected);

    std::vector<uint64_t> visited, expected_rows;
    for (uint64_t r = 0; r < rows; ++r) {
        if (expected[r * ROW_LENGTH] != 0) expected_rows.push_back(r);
    }
    EXPECT_TRUE(ForEachDataRowFrozen(path, fd, rows, ROW_LENGTH, [&](uint64_t row, const char *ptr) {
        if (ptr[0] != 0) visited.push_back(row);
        EXPECT_EQ(std::string(ptr, ROW_LENGTH), expected.substr(row * ROW_LENGTH, ROW_LENGTH)) << "row " << row;
    })) << "a damaged block leaves the walk complete";
    EXPECT_EQ(visited, expected_rows);
    EXPECT_GE(DamagedBlockReads(), damaged_before + 2);

    EXPECT_FALSE(ThawBlock(fd, *map, 3));
    EXPECT_TRUE(map->IsFrozen(3));
    EXPECT_EQ(ReadAll(), file_before) << "the damaged image is left exactly as it was";
}

// I2: a decoder that cannot allocate is a failure, never absent rows (an index built from it would miss them for good), and it is not damage.
TEST_F(FrozenFileTest, ADecoderThatCannotAllocateFailsTheReadInsteadOfReadingAbsentRows) {
    ASSERT_EQ(FreezeBlock(fd, *map, 3), FreezeResult::kFrozen);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    const uint64_t damaged_before = DamagedBlockReads();
    SetDecoderAllocationFailsForTests(true);
    std::string got(snapshot.size(), '\x7f');
    errno = 0;
    EXPECT_EQ(PreadRaw(fd, *map, got.data(), got.size(), 0), -1);
    EXPECT_EQ(errno, ENOMEM);
    EXPECT_FALSE(ForEachDataRowFrozen(path, fd, rows, ROW_LENGTH, [](uint64_t, const char *) {}));
    std::vector<char> buffer;
    EXPECT_THROW((void)MaterializeRows(*map, static_cast<const char *>(mapped), 0, rows, buffer), std::bad_alloc);
    EXPECT_THROW(xstore::scanlock::ScanUnderReadLock(
                     path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0, [](const char *, unsigned long long, unsigned long long) { return true; },
                     [] {}),
                 std::bad_alloc);
    EXPECT_FALSE(ThawBlock(fd, *map, 3));
    EXPECT_EQ(DamagedBlockReads(), damaged_before) << "not counted as damage";
    SetDecoderAllocationFailsForTests(false);
    EXPECT_TRUE(map->IsFrozen(3));
    ASSERT_EQ(PreadRaw(fd, *map, got.data(), got.size(), 0), static_cast<ssize_t>(got.size()));
    EXPECT_EQ(got, snapshot);
    munmap(mapped, snapshot.size());
}

// M1: with 50000-byte rows a zone-map block (41 rows) is cut into parts of 6 and part 7 is empty, so the first row of block 7 (42) lies past the end of
// block 6 (41) and inside block 8, the first part of the next zone-map block. In a failed file the raw walk goes block by block: it must stop at
// block 6's own end, or it reads block 8's image as row 41.
TEST_F(FrozenFileTest, AFailedFileWithAnEmptyPartReadsEachRawBlockOnlyToItsOwnEnd) {
    constexpr uint16_t WIDE = 50000;
    const Geometry g = Geometry::For(WIDE);
    // 41 rows per zone-map block: parts of 6 rows and an empty part 7 with 8 parts. With 4 parts (parts of 11 rows) no part is empty, and no row length up to
    // 65535 bytes (at least 32 rows per zone-map block) makes one, so there is no such geometry to test.
    if (g.RowCount(7) != 0 || Geometry::PARTS != 8) GTEST_SKIP() << "this part count has no empty part";
    ASSERT_EQ(g.RowCount(7), 0u);
    ASSERT_GT(g.FirstRow(7), g.FirstRow(8)) << "the geometry this test is about";
    const std::string wide_path = (fs::current_path() / "DataStore" / "2024.XSTORE").string();
    const uint64_t wide_rows = g.rows_per_zone_block * 2;
    const int wfd = open(wide_path.c_str(), O_RDWR | O_CREAT, 0644);
    ASSERT_GE(wfd, 0);
    ASSERT_EQ(ftruncate(wfd, static_cast<off_t>(wide_rows * WIDE)), 0);
    for (uint64_t r = 0; r < wide_rows; ++r) WriteLiveRow(wfd, WIDE, r);
    std::string wide(wide_rows * WIDE, '\0');
    ASSERT_EQ(pread(wfd, wide.data(), wide.size(), 0), static_cast<ssize_t>(wide.size()));
    const std::shared_ptr<FreezeMap> wide_map = FreezeRegistry::Instance().GetOrCreate(wide_path, WIDE, wide_rows);
    ASSERT_EQ(FreezeBlock(wfd, *wide_map, 8), FreezeResult::kFrozen);
    {
        std::lock_guard op(wide_map->op_mutex());
        ASSERT_TRUE(wide_map->MarkFailed());
    }
    void *mapped = mmap(nullptr, wide.size(), PROT_READ, MAP_SHARED, wfd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    std::vector<char> buffer;
    EXPECT_EQ(std::string(MaterializeRows(*wide_map, static_cast<const char *>(mapped), 0, wide_rows, buffer), wide.size()), wide) << "MaterializeRows";
    std::string got(wide.size(), '\x7f');
    ASSERT_EQ(PreadRaw(wfd, *wide_map, got.data(), got.size(), 0), static_cast<ssize_t>(got.size()));
    EXPECT_EQ(got, wide) << "PreadRaw";
    uint64_t next = 0;
    EXPECT_TRUE(ForEachDataRowFrozen(wide_path, wfd, wide_rows, WIDE, [&](uint64_t row, const char *ptr) {
        EXPECT_EQ(row, next++);
        EXPECT_EQ(std::string(ptr, WIDE), wide.substr(row * WIDE, WIDE)) << "row " << row;
    }));
    EXPECT_EQ(next, wide_rows);
    munmap(mapped, wide.size());
    close(wfd);
}

// M2: the decoded rows come from the byte offset, whatever first_row_in_year says (it only places the chunk boundaries).
TEST_F(FrozenFileTest, ScanUnderReadLockTakesTheRowsFromTheOffsetNotFromFirstRowInYear) {
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    for (const uint64_t b : {0ull, 1ull, 2ull}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen);
    std::string seen;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 50 * ROW_LENGTH, 300 * ROW_LENGTH, ROW_LENGTH, 0,
        [&](const char *rows_base, unsigned long long n, unsigned long long) {
            seen.append(rows_base, n * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_EQ(seen, snapshot.substr(50 * ROW_LENGTH, 300 * ROW_LENGTH));
    munmap(mapped, snapshot.size());
}

// M6 / F6: a reader whose row length is not the map's is refused (false, or an exception for a scan), never handed a buffer of another stride.
TEST_F(FrozenFileTest, AReaderWithAnotherRowLengthIsRefused) {
    ASSERT_EQ(FreezeBlock(fd, *map, 2), FreezeResult::kFrozen);
    constexpr uint16_t HALF = ROW_LENGTH / 2;
    int calls = 0;
    EXPECT_FALSE(ForEachDataRowFrozen(path, fd, rows * 2, HALF, [&](uint64_t, const char *) { ++calls; }));
    EXPECT_EQ(calls, 0);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    try {
        xstore::scanlock::ScanUnderReadLock(
            path, mapped, 0, rows * ROW_LENGTH, HALF, 0, [](const char *, unsigned long long, unsigned long long) { return true; }, [] {});
        ADD_FAILURE() << "the scan was not refused";
    } catch (const std::runtime_error &e) {   // what() can reach a client: the file's name, never the server's path
        const std::string what = e.what();
        EXPECT_NE(what.find(std::filesystem::path(path).filename().string()), std::string::npos) << what;
        EXPECT_EQ(what.find(std::filesystem::path(path).parent_path().string()), std::string::npos) << what;
    }
    munmap(mapped, snapshot.size());
}

// Chunking off over a region larger than one slice (FREEZE_SCAN_SLICE_BYTES): several calls, in order, covering the region once, frozen blocks decoded
// in the first slice and the last.
TEST_F(FrozenFileTest, AScanWithChunkingOffReadsARegionLargerThanASliceInOrderedSlices) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t big_rows = (XStoreTunables::FREEZE_SCAN_SLICE_BYTES / ROW_LENGTH / g.rows_per_zone_block + 3) * g.rows_per_zone_block;
    ASSERT_EQ(ftruncate(fd, static_cast<off_t>(big_rows * ROW_LENGTH)), 0);
    const uint64_t last_zone_first = big_rows - g.rows_per_zone_block;
    for (uint64_t r = last_zone_first; r < last_zone_first + 400; ++r) WriteLiveRow(fd, ROW_LENGTH, r);
    rows = big_rows;
    snapshot = ReadAll();
    FreezeRegistry::Instance().Clear();
    map = FreezeRegistry::Instance().GetOrCreate(path, ROW_LENGTH, rows);
    ASSERT_EQ(FreezeBlock(fd, *map, 0), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, g.BlockOfRow(last_zone_first)), FreezeResult::kFrozen);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    xstore::scanlock::Config config;
    config.chunk_bytes = 0;
    xstore::scanlock::Set(config);
    int calls = 0;
    std::string seen;
    xstore::scanlock::ScanUnderReadLock(
        path, mapped, 0, rows * ROW_LENGTH, ROW_LENGTH, 0,
        [&](const char *rows_base, unsigned long long n, unsigned long long row_offset) {
            ++calls;
            EXPECT_EQ(row_offset * ROW_LENGTH, seen.size());
            EXPECT_LE(n * ROW_LENGTH, XStoreTunables::FREEZE_SCAN_SLICE_BYTES + g.rows_per_zone_block * ROW_LENGTH) << "bounded";
            seen.append(rows_base, n * ROW_LENGTH);
            return true;
        },
        [] {});
    EXPECT_GE(calls, 2);
    EXPECT_TRUE(seen == snapshot) << "the rows of the whole region, decoded where frozen";
    munmap(mapped, snapshot.size());
}


// M6, fix round 2: the refusal must not depend on a range test done in the wrong row length. A narrow reader over block 2's bytes counts rows that
// the map would place in block 4 (raw); a wide reader over block 14's bytes counts rows the map places in blocks 6-8 (raw). Both are refused.
TEST_F(FrozenFileTest, AReaderWithAnotherRowLengthIsRefusedWhereverItsRowsFallInTheMap) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t narrow_block = ZONE1 / 4, wide_block = 2 * ZONE1 - 2;   // 2 and 14 with 8 parts
    ASSERT_EQ(FreezeBlock(fd, *map, narrow_block), FreezeResult::kFrozen);
    ASSERT_EQ(FreezeBlock(fd, *map, wide_block), FreezeResult::kFrozen);
    void *mapped = mmap(nullptr, snapshot.size(), PROT_READ, MAP_SHARED, fd, 0);
    ASSERT_NE(mapped, MAP_FAILED);
    const auto body = [](const char *, unsigned long long, unsigned long long) { return true; };

    constexpr uint16_t NARROW = ROW_LENGTH / 2;
    const uint64_t narrow_first = g.FirstRow(narrow_block) * 2, narrow_end = narrow_first + g.RowCount(narrow_block) * 2;   // block 2's bytes
    ASSERT_FALSE(map->AnyFrozenInRows(narrow_first, narrow_end)) << "the case: read as map rows, the range misses every frozen block";
    EXPECT_FALSE(ForEachDataRowFrozen(path, fd, narrow_end, NARROW, [](uint64_t, const char *) {}, narrow_first));
    EXPECT_THROW(xstore::scanlock::ScanUnderReadLock(path, mapped, narrow_first * NARROW, (narrow_end - narrow_first) * NARROW, NARROW, narrow_first,
                                                     body, [] {}),
                 std::runtime_error);

    constexpr uint16_t WIDE = ROW_LENGTH * 2;
    const uint64_t wide_first = g.FirstRow(wide_block) / 2, wide_end = wide_first + g.RowCount(wide_block) / 2;   // block 14's bytes (from a whole wide row)
    ASSERT_FALSE(map->AnyFrozenInRows(wide_first, wide_end)) << "the case: read as map rows, the range misses every frozen block";
    EXPECT_FALSE(ForEachDataRowFrozen(path, fd, wide_end, WIDE, [](uint64_t, const char *) {}, wide_first));
    EXPECT_THROW(xstore::scanlock::ScanUnderReadLock(path, mapped, wide_first * WIDE, (wide_end - wide_first) * WIDE, WIDE, wide_first, body, [] {}),
                 std::runtime_error);
    munmap(mapped, snapshot.size());
}

// ---- writers (Task 6): LockThawedRows / LockThawedBytes with counting take/drop instead of a real lock ----

TEST_F(FrozenFileTest, LockThawedRowsTakesTheLockOnceWhenTheRowsBlockIsRaw) {
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t row_offset = g.ByteOffset(0) + 3 * ROW_LENGTH;
    int taken = 0, dropped = 0;
    EXPECT_TRUE(LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved)) << "nothing frozen in the process";
    EXPECT_EQ(taken, 1);
    EXPECT_EQ(dropped, 0);
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    taken = dropped = 0;
    EXPECT_TRUE(LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved)) << "another block of the file is frozen";
    EXPECT_EQ(taken, 1);
    EXPECT_EQ(dropped, 0);
    EXPECT_TRUE(map->IsFrozen(1)) << "a block the write does not touch stays frozen";
}

// D5 / F4: a thaw that fails before its journal record is whole refuses the write at once (one attempt, no spinning); once the thaw can succeed the
// writer gets its lock over a raw block.
TEST_F(FrozenFileTest, LockThawedRowsRefusesAtOnceWhenTheThawFailsAndWorksOnceItCanThaw) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t row_offsets[2] = {g.ByteOffset(1) + 3 * ROW_LENGTH, g.ByteOffset(1) + 9 * ROW_LENGTH};
    int journal_writes = 0;
    SetFaultHookForTests([&](FaultPoint point) {
        if (point != FaultPoint::kJournalWrite) return false;
        ++journal_writes;
        return true;
    });
    int taken = 0, dropped = 0;
    EXPECT_THROW((void)LockThawedRows(path, fd, row_offsets, 2, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved), std::runtime_error);
    EXPECT_EQ(journal_writes, 1) << "one thaw attempt, then the write is refused";
    EXPECT_EQ(taken, 1);
    EXPECT_EQ(dropped, 1) << "every lock that was taken was dropped again";
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_FALSE(map->failed()) << "nothing whole was journaled: an ordinary error";
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    SetFaultHookForTests({});
    taken = dropped = 0;
    EXPECT_TRUE(LockThawedRows(path, fd, row_offsets, 2, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved));
    EXPECT_EQ(taken, 2) << "lock, see the frozen block, drop, thaw, lock again";
    EXPECT_EQ(dropped, 1);
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(ReadAllRaw() == snapshot);
}

// A freeze that completes between the thaw and the lock (here: from inside take(), which stands in for the moment before the real lock is granted)
// is seen under the lock: the writer drops it and thaws again.
TEST_F(FrozenFileTest, LockThawedRowsRetriesWhenAFreezeSlipsInBetweenTheThawAndTheLock) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const Geometry g = Geometry::For(ROW_LENGTH);
    const uint64_t row_offset = g.ByteOffset(1);
    int taken = 0, dropped = 0;
    const auto take = [&] {
        if (++taken <= 3) (void)FreezeBlock(fd, *map, 1);
    };
    EXPECT_TRUE(LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, take, [&] { ++dropped; }, NotRemoved));
    EXPECT_EQ(taken, 4);
    EXPECT_EQ(dropped, 3);
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(ReadAllRaw() == snapshot);
}

// The byte-range variant (a range delete) thaws every frozen block it overlaps, and only those.
TEST_F(FrozenFileTest, LockThawedBytesThawsEveryFrozenBlockOfTheRangeAndNoOther) {
    for (const uint64_t b : {1u, 2u, 3u, 5u}) ASSERT_EQ(FreezeBlock(fd, *map, b), FreezeResult::kFrozen) << b;
    const Geometry g = Geometry::For(ROW_LENGTH);
    int taken = 0, dropped = 0;
    // From the last row of block 1 to the first row of block 3.
    EXPECT_TRUE(LockThawedBytes(path, fd, g.ByteOffset(2) - ROW_LENGTH, g.ByteOffset(3) + ROW_LENGTH, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved));
    EXPECT_EQ(taken, 2);
    EXPECT_EQ(dropped, 1);
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(2));
    EXPECT_FALSE(map->IsFrozen(3));
    EXPECT_TRUE(map->IsFrozen(5));
    EXPECT_TRUE(ReadAllRaw() == snapshot);
}

// A thaw that finds the map retired while the writer's database is gone returns false with the lock dropped and writes nothing: the caller takes
// its "DB removed" exit.
TEST_F(FrozenFileTest, LockThawedRowsGivesUpWithoutWritingWhenTheMapIsRetiredAndTheDatabaseRemoved) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const std::string before = ReadAll();
    const uint64_t row_offset = Geometry::For(ROW_LENGTH).ByteOffset(1);
    int taken = 0, dropped = 0;
    EXPECT_FALSE(LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, [&] { ++taken; }, [&] {
        ++dropped;
        FreezeRegistry::Instance().Drop(path);   // the removal, between the writer's look and its thaw
    }, [] { return true; }));
    EXPECT_EQ(taken, 1);
    EXPECT_EQ(dropped, 1);
    EXPECT_TRUE(map->retired());
    EXPECT_TRUE(ReadAll() == before) << "nothing was thawed or written";
}

// A retired map alone is not a removed database (one year was removed): the writer looks again, finds no map and keeps its lock.
TEST_F(FrozenFileTest, LockThawedRowsLooksAgainWhenTheMapIsRetiredButTheDatabaseIsNotRemoved) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const uint64_t row_offset = Geometry::For(ROW_LENGTH).ByteOffset(1);
    int taken = 0, dropped = 0, asked = 0;
    EXPECT_TRUE(LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, [&] { ++taken; }, [&] {
        ++dropped;
        FreezeRegistry::Instance().Drop(path);
    }, [&] { ++asked; return false; }));
    EXPECT_EQ(asked, 1);
    EXPECT_EQ(taken, 2) << "the lock is held";
    EXPECT_EQ(dropped, 1);
}

// A year removed and re-created (and frozen again) while a writer still holds the old descriptor: the map is the new file's, and a thaw through
// the old descriptor would write the old file's rows nowhere and publish the new file's image as raw. Refused as removed, nothing touched.
TEST_F(FrozenFileTest, LockThawedRowsNeverThawsThroughADescriptorOfAnUnlinkedFile) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    fs::copy_file(path, path + ".new");
    ASSERT_EQ(unlink(path.c_str()), 0);
    fs::rename(path + ".new", path);
    FreezeRegistry::Instance().Drop(path);
    map = FreezeRegistry::Instance().GetOrCreate(path, ROW_LENGTH, rows);
    ASSERT_TRUE(map->Load());
    ASSERT_TRUE(map->IsFrozen(1));
    const std::string old_file = ReadAll();
    const uint64_t row_offset = Geometry::For(ROW_LENGTH).ByteOffset(1);
    int taken = 0, dropped = 0;
    bool locked = true;
    EXPECT_NO_THROW(locked = LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved));
    EXPECT_FALSE(locked);
    EXPECT_EQ(taken, 1);
    EXPECT_EQ(dropped, 1);
    EXPECT_TRUE(map->IsFrozen(1)) << "the new file's block was not touched";
    EXPECT_TRUE(ReadAll() == old_file) << "nor the old one";
    close(fd);
    fd = open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    EXPECT_TRUE(ReadAllRaw() == snapshot);
}

// F6: a map of another row length refuses the writer (its block numbers would not be the writer's).
TEST_F(FrozenFileTest, LockThawedRowsRefusesAWriterOfAnotherRowLength) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    const uint64_t row_offset = 0;
    int taken = 0, dropped = 0;
    EXPECT_THROW((void)LockThawedRows(path, fd, &row_offset, 1, ROW_LENGTH / 2, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved), std::runtime_error);
    EXPECT_EQ(taken, 1);
    EXPECT_EQ(dropped, 1);
}

// ---- out of memory around the journal record (D1) ----

// A std::bad_alloc after the record is durable: no exception, the file fail-stopped (record kept), and a restart redoes the record.
TEST_F(FrozenFileTest, OutOfMemoryAfterTheJournalRecordFailStopsAndARestartRedoesIt) {
    for (const bool thaw : {false, true}) {
        for (const Step at : {Step::kJournalWritten, Step::kDataSynced, Step::kMapSaved}) {
            SCOPED_TRACE(std::string(thaw ? "thaw" : "freeze") + " at step " + std::to_string(static_cast<int>(at)));
            FreshFile();
            if (thaw) {
                ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
            }
            bool thrown = false;
            SetStepHookForTests([&](Step step) {
                if (step == at && !thrown) {
                    thrown = true;
                    throw std::bad_alloc();
                }
            });
            if (thaw) {
                bool thawed = true;
                EXPECT_NO_THROW(thawed = ThawBlock(fd, *map, 1));
                EXPECT_FALSE(thawed);
            } else {
                FreezeResult result = FreezeResult::kFrozen;
                EXPECT_NO_THROW(result = FreezeBlock(fd, *map, 1));
                EXPECT_EQ(result, FreezeResult::kError);
            }
            EXPECT_TRUE(thrown);
            SetStepHookForTests({});
            ExpectFailStopped();
            Restart();
            EXPECT_EQ(map->IsFrozen(1), !thaw) << "the record was redone";
            EXPECT_TRUE(JournalBytes().empty());
            EXPECT_TRUE(ReadAllRaw() == snapshot);
        }
    }
}

// Inside the journal write the phase decides: before the record is whole nothing failed; once it is whole (here: at the directory sync, whose
// argument was once built there) the file is fail-stopped; an old record that cannot be looked at for lack of memory is treated as live.
TEST_F(FrozenFileTest, OutOfMemoryInTheJournalWriteFailStopsOnlyWhenAWholeRecordCanBeOnDisk) {
    ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
    SetFaultHookForTests([](FaultPoint point) -> bool {
        if (point == FaultPoint::kJournalWrite) throw std::bad_alloc();
        return false;
    });
    bool thawed = true;
    EXPECT_NO_THROW(thawed = ThawBlock(fd, *map, 1));
    EXPECT_FALSE(thawed);
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
    SetFaultHookForTests({});
    EXPECT_TRUE(ThawBlock(fd, *map, 1)) << "the torn leftover is discarded";
    EXPECT_TRUE(ReadAllRaw() == snapshot);

    for (const int sync_call : {1, 2}) {   // before the record's fdatasync, and before the directory sync
        SCOPED_TRACE("journal sync call " + std::to_string(sync_call));
        FreshFile();
        ASSERT_EQ(FreezeBlock(fd, *map, 1), FreezeResult::kFrozen);
        Restart();   // a fresh map: its first record syncs the directory too
        int calls = 0;
        SetFaultHookForTests([&](FaultPoint point) -> bool {
            if (point == FaultPoint::kJournalSync && ++calls == sync_call) throw std::bad_alloc();
            return false;
        });
        thawed = true;
        EXPECT_NO_THROW(thawed = ThawBlock(fd, *map, 1));
        EXPECT_FALSE(thawed);
        EXPECT_EQ(calls, sync_call);
        SetFaultHookForTests({});
        ExpectFailStopped();
        Restart();
        EXPECT_FALSE(map->IsFrozen(1));
        EXPECT_TRUE(ReadAllRaw() == snapshot);
    }

    FreshFile();
    std::ofstream(JournalFile(), std::ios::binary) << std::string(100, 'x');   // a leftover the write must look at
    SetFaultHookForTests([](FaultPoint point) -> bool {
        if (point == FaultPoint::kJournalRead) throw std::bad_alloc();
        return false;
    });
    FreezeResult result = FreezeResult::kFrozen;
    EXPECT_NO_THROW(result = FreezeBlock(fd, *map, 1));
    EXPECT_EQ(result, FreezeResult::kError);
    EXPECT_TRUE(map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_EQ(JournalBytes(), std::string(100, 'x'));
}

// Start-up recovery that runs out of memory, before or after it redid the record, fails the file and keeps the record for the next start.
TEST_F(FrozenFileTest, OutOfMemoryDuringJournalRecoveryFailStopsAndKeepsTheRecord) {
    for (const bool before_redo : {true, false}) {
        SCOPED_TRACE(before_redo ? "while reading the journal" : "after the redo");
        FreshFile();
        SetStepHookForTests([](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
        EXPECT_THROW((void)FreezeBlock(fd, *map, 1), CrashInjected);
        SetStepHookForTests({});
        if (before_redo) {
            SetFaultHookForTests([](FaultPoint point) -> bool {
                if (point == FaultPoint::kJournalRead) throw std::bad_alloc();
                return false;
            });
        } else {
            SetStepHookForTests([](Step step) { if (step == Step::kMapSaved) throw std::bad_alloc(); });
        }
        RecoveryResult result;
        EXPECT_NO_THROW(result = RestartWithoutCheck());
        EXPECT_FALSE(result.ok);
        SetFaultHookForTests({});
        SetStepHookForTests({});
        ExpectFailStopped();
        Restart();
        EXPECT_TRUE(map->IsFrozen(1));
        EXPECT_TRUE(ReadAllRaw() == snapshot);
    }
}

TEST_F(FrozenFileTest, AThawOfSeveralBlocksUsesOneJournalRecordAndOneDataSync) {
    for (const uint64_t block : Blocks{1, 2, ZONE1 + 1}) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    int records = 0, synced = 0;
    SetStepHookForTests([&](Step step) {
        records += step == Step::kJournalWritten;
        synced += step == Step::kDataSynced;
    });
    const std::array<uint64_t, 4> blocks{1, 2, 3, ZONE1 + 1};   // 3 is raw already: left out of the record
    EXPECT_TRUE(ThawBlocks(fd, *map, blocks));
    EXPECT_EQ(records, 1);
    EXPECT_EQ(synced, 0) << "the data sync is left to the settle";
    EXPECT_EQ(map->PendingThaws(), 3u);
    EXPECT_GT(fs::file_size(JournalFile()), 0u);
    EXPECT_EQ(SettlePendingThaws(path), SettleResult::kSettled);
    SetStepHookForTests({});
    EXPECT_EQ(synced, 1);
    EXPECT_EQ(map->PendingThaws(), 0u);
    for (const uint64_t block : blocks) EXPECT_FALSE(map->IsFrozen(block));
    EXPECT_EQ(ReadAll(), snapshot);
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    std::array<uint64_t, XStoreTunables::FREEZE_BATCH_BLOCKS + 1> many{};
    std::iota(many.begin(), many.end(), uint64_t{0});
    EXPECT_THROW((void)ThawBlocks(fd, *map, many), std::invalid_argument);
}

TEST_F(FrozenFileTest, AThawBatchCrashedAtAnyStepIsRecoveredToTheSameRows) {
    const std::array<uint64_t, 3> blocks{1, 2, 4};
    // kDataWritten is reached once per block: crash after the first and after the last.
    for (const auto &[crash_at, nth] : {std::pair{Step::kJournalWritten, 1}, std::pair{Step::kDataWritten, 1}, std::pair{Step::kDataWritten, 3},
                                        std::pair{Step::kDataSynced, 1}, std::pair{Step::kMapSaved, 1}}) {
        SCOPED_TRACE("step " + std::to_string(static_cast<int>(crash_at)) + " time " + std::to_string(nth));
        FreshFile();
        for (const uint64_t block : blocks) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
        int seen = 0;
        SetStepHookForTests([&](Step step) { if (step == crash_at && ++seen == nth) throw CrashInjected{}; });
        EXPECT_THROW({ (void)ThawBlocks(fd, *map, blocks); (void)SettlePendingThaws(path); }, CrashInjected);   // kDataSynced and kMapSaved are in the settle
        SetStepHookForTests({});
        EXPECT_FALSE(map->failed()) << "a crash runs no fail-stop code";
        Restart();
        EXPECT_EQ(ReadAllRaw(), snapshot);
        for (const uint64_t block : blocks) EXPECT_FALSE(map->IsFrozen(block)) << "a journalled thaw is completed by the recovery";
    }
}

TEST_F(FrozenFileTest, ATornThawBatchRecordLeavesEveryBlockFrozen) {
    const std::array<uint64_t, 3> blocks{1, 2, 4};
    for (const uint64_t block : blocks) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    SetStepHookForTests([](Step step) { if (step == Step::kJournalWritten) throw CrashInjected{}; });
    EXPECT_THROW((void)ThawBlocks(fd, *map, blocks), CrashInjected);
    SetStepHookForTests({});
    fs::resize_file(JournalFile(), fs::file_size(JournalFile()) / 2);
    Restart();
    for (const uint64_t block : blocks) EXPECT_TRUE(map->IsFrozen(block));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, AThawBatchThatFailsAtItsSecondBlockKeepsTheFirstAndLeavesTheRestFrozen) {
    const std::array<uint64_t, 3> blocks{1, 2, 4};
    for (const uint64_t block : blocks) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    int writes = 0;
    SetFaultHookForTests([&](FaultPoint point) { return point == FaultPoint::kPartialWrite && ++writes == 2; });
    EXPECT_FALSE(ThawBlocks(fd, *map, blocks));
    SetFaultHookForTests({});
    EXPECT_FALSE(map->failed());
    EXPECT_FALSE(map->IsFrozen(1));
    EXPECT_TRUE(map->IsFrozen(2));
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(fs::file_size(JournalFile()), 0u);
    EXPECT_EQ(ReadAllRaw(), snapshot);
    EXPECT_TRUE(ThawBlocks(fd, *map, blocks));
    EXPECT_EQ(ReadAll(), snapshot);
}

TEST_F(FrozenFileTest, AThawBatchWhoseDataSyncFailsIsFailStoppedAndRedoneAtRestart) {
    const std::array<uint64_t, 2> blocks{1, 2};
    for (const uint64_t block : blocks) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    SetFaultHookForTests([](FaultPoint point) { return point == FaultPoint::kDataSync; });
    EXPECT_TRUE(ThawBlocks(fd, *map, blocks)) << "its own flush is the journal record";
    EXPECT_EQ(SettlePendingThaws(path), SettleResult::kFailed);
    SetFaultHookForTests({});
    ExpectFailStopped();
    Restart();
    for (const uint64_t block : blocks) EXPECT_FALSE(map->IsFrozen(block));
    EXPECT_EQ(ReadAllRaw(), snapshot);
}

TEST_F(FrozenFileTest, ADamagedBlockStaysFrozenAndTheOthersOfItsBatchThaw) {
    const std::array<uint64_t, 2> blocks{1, 2};
    for (const uint64_t block : blocks) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    const off_t at = static_cast<off_t>(Geometry::For(ROW_LENGTH).ByteOffset(1) + 100);
    char byte = 0;
    ASSERT_EQ(pread(fd, &byte, 1, at), 1);
    byte = static_cast<char>(byte ^ 0x55);
    ASSERT_EQ(pwrite(fd, &byte, 1, at), 1);
    EXPECT_FALSE(ThawBlocks(fd, *map, blocks));
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(2));
    EXPECT_FALSE(map->failed());
}

TEST_F(FrozenFileTest, AWriteIntoSeveralFrozenBlocksThawsThemUnderOneRecord) {
    for (const uint64_t block : {1u, 2u, 4u}) ASSERT_EQ(FreezeBlock(fd, *map, block), FreezeResult::kFrozen);
    const Geometry g = Geometry::For(ROW_LENGTH);
    const std::array<uint64_t, 3> offsets{g.ByteOffset(1), g.ByteOffset(2), g.ByteOffset(4)};
    int records = 0, taken = 0, dropped = 0;
    SetStepHookForTests([&](Step step) { records += step == Step::kJournalWritten; });
    EXPECT_TRUE(LockThawedRows(path, fd, offsets.data(), offsets.size(), ROW_LENGTH, [&] { ++taken; }, [&] { ++dropped; }, NotRemoved));
    SetStepHookForTests({});
    EXPECT_EQ(records, 1);
    EXPECT_EQ(taken, 2);
    EXPECT_EQ(dropped, 1);
    EXPECT_EQ(ReadAll(), snapshot);
}

}  // namespace
