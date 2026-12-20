// Block geometry, the per-file frozen state, its .frz persistence and the process-wide "anything frozen" gate.
#include <gtest/gtest.h>

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <functional>
#include <filesystem>
#include <fstream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "include/XStore/XStore_Crc32c.h"
#include "include/XStore/XStore_FreezeMap.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "XStoreTestSupport.h"

namespace {
using namespace xstore::frozen;
namespace fs = std::filesystem;

TEST(FreezeGeometryTest, BlocksTileTheYearWithoutGapsOrOverlap) {
    for (const uint16_t row_length : {uint16_t{128}, uint16_t{704}, uint16_t{1408}, uint16_t{4000}}) {
        const Geometry g = Geometry::For(row_length);
        const uint64_t total_rows = 5 * g.rows_per_zone_block + 17;
        uint64_t next_row = 0;
        for (uint64_t block = 0; block < g.BlockCountForRows(total_rows); ++block) {
            if (g.RowCount(block) == 0) continue;
            EXPECT_EQ(g.FirstRow(block), next_row) << "row_length " << row_length << " block " << block;
            next_row = g.FirstRow(block) + g.RowCount(block);
        }
        EXPECT_GE(next_row, total_rows);
        for (uint64_t row = 0; row < total_rows; row += 37) {
            const uint64_t block = g.BlockOfRow(row);
            EXPECT_GE(row, g.FirstRow(block));
            EXPECT_LT(row, g.FirstRow(block) + g.RowCount(block));
        }
    }
}

TEST(FreezeGeometryTest, AFreezeBlockNeverCrossesAZoneMapBlock) {
    const Geometry g = Geometry::For(1408);
    for (uint64_t block = 0; block < 64; ++block) {
        if (g.RowCount(block) == 0) continue;
        EXPECT_EQ(g.FirstRow(block) / g.rows_per_zone_block, (g.FirstRow(block) + g.RowCount(block) - 1) / g.rows_per_zone_block);
    }
}

TEST(FreezeGeometryTest, OnlyWholeAndBigEnoughBlocksAreFreezable) {
    const Geometry g = Geometry::For(1408);
    const uint64_t rows = g.rows_per_zone_block * 2;
    EXPECT_TRUE(g.Freezable(0, rows));
    EXPECT_FALSE(g.Freezable(g.BlockCountForRows(rows) - 1, rows - 1)) << "a block that ends past the file";
    const Geometry tiny = Geometry::For(60000);   // 34 rows per zone block: with 8 parts, parts of 5 rows = 300 kB and part 7 is empty; with 4 parts, 9 + 9 + 9 + 7
    EXPECT_EQ(tiny.rows_per_zone_block, 34u);
    EXPECT_GE(tiny.ByteLength(0), XStoreTunables::FREEZE_MIN_BLOCK_BYTES);
    // A part is empty only when the rounded-up part size already covers the zone block: with 8 parts this happens for rows this wide, with 4 parts for no row length (at most 65535 bytes, so at least 32 rows).
    const uint64_t part_rows = (34 + Geometry::PARTS - 1) / Geometry::PARTS;
    const bool last_part_empty = part_rows * (Geometry::PARTS - 1) >= 34;
    EXPECT_EQ(tiny.RowCount(Geometry::PARTS - 1) == 0, last_part_empty);
    EXPECT_EQ(tiny.Freezable(Geometry::PARTS - 1, 1000), !last_part_empty);
}

// The .frz layout (XStore_FreezeMap.cpp), rebuilt here so the hostile files below carry a valid CRC and test the bounds, not the checksum.
struct TestFrzHeader {
    uint32_t magic = 0x315A5246;
    uint32_t version = 1;
    uint32_t row_length = 1408;
    uint32_t parts = static_cast<uint32_t>(Geometry::PARTS);
    uint64_t total_rows = 40000;
    uint64_t count = 0;
    uint32_t crc = 0;
    uint32_t pad = 0;
};
static_assert(sizeof(TestFrzHeader) == 40);
struct TestFrzEntry {
    uint64_t block;
    uint64_t sequence;
    uint32_t image_length;
    uint32_t pad;
};
static_assert(sizeof(TestFrzEntry) == 24);

void WriteFrz(const std::string &data_path, TestFrzHeader header, const std::vector<TestFrzEntry> &entries) {
    header.crc = 0;
    uint32_t crc = Crc32cInit();
    crc = Crc32cUpdate(crc, &header, sizeof header);
    if (!entries.empty()) crc = Crc32cUpdate(crc, entries.data(), entries.size() * sizeof(TestFrzEntry));
    header.crc = Crc32cFinal(crc);
    std::ofstream out(FreezeMap::FrzPath(data_path), std::ios::binary | std::ios::trunc);
    out.write(reinterpret_cast<const char *>(&header), sizeof header);
    if (!entries.empty()) out.write(reinterpret_cast<const char *>(entries.data()), static_cast<std::streamsize>(entries.size() * sizeof(TestFrzEntry)));
}

class FreezeMapFiles : public ::testing::Test {
protected:
    void SetUp() override {
        scratch = std::make_unique<xstore_test::ScratchDir>("xstore_freezemap");
        path = (fs::current_path() / "DataStore" / "2023.XSTORE").string();
        std::ofstream(path).put('\0');
        FreezeRegistry::Instance().Clear();
    }
    void TearDown() override { FreezeRegistry::Instance().Clear(); }
    // A fresh map of `path` loading whatever .frz is on disk.
    bool FreshLoad(uint64_t total_rows = 40000) {
        FreezeRegistry::Instance().Clear();
        return FreezeRegistry::Instance().GetOrCreate(path, 1408, total_rows)->Load();
    }
    std::unique_ptr<xstore_test::ScratchDir> scratch;
    std::string path;
};

TEST_F(FreezeMapFiles, TheGateIsClosedUntilABlockIsFrozenAndOpensAgainWhenItIsThawed) {
    EXPECT_FALSE(FreezeRegistry::Any());
    EXPECT_EQ(MapFor(path), nullptr);
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    EXPECT_FALSE(FreezeRegistry::Any()) << "a map with nothing frozen costs nothing";
    map->SetFrozen(3, 5000, 1);
    EXPECT_TRUE(FreezeRegistry::Any());
    EXPECT_EQ(MapFor(path), map);
    EXPECT_TRUE(map->IsFrozen(3));
    EXPECT_EQ(map->FrozenLength(3), 5000u);
    map->SetRaw(3, 2);
    EXPECT_FALSE(FreezeRegistry::Any());
    EXPECT_FALSE(map->IsFrozen(3));
}

TEST_F(FreezeMapFiles, RangeQueriesOverTheFrozenBlocks) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    const Geometry &g = map->geometry();
    map->SetFrozen(2, 100, 1);
    map->SetFrozen(5, 100, 1);
    EXPECT_TRUE(map->AnyFrozenInRows(g.FirstRow(2), g.FirstRow(2) + 1));
    EXPECT_FALSE(map->AnyFrozenInRows(0, g.FirstRow(2)));
    EXPECT_FALSE(map->AnyFrozenInRows(g.FirstRow(3), g.FirstRow(5)));
    EXPECT_TRUE(map->AnyFrozenInRows(g.FirstRow(4), g.FirstRow(5) + 1));
    EXPECT_TRUE(map->AnyFrozenInBytes(g.ByteOffset(5) + 10, g.ByteOffset(5) + 20));
    EXPECT_FALSE(map->AnyFrozenInBytes(g.ByteOffset(3), g.ByteOffset(5)));
    EXPECT_TRUE(map->AnyFrozenInBytes(g.ByteOffset(5), UINT64_MAX)) << "an open-ended byte range does not wrap to an empty one";
    EXPECT_FALSE(map->AnyFrozenInBytes(g.ByteOffset(6), UINT64_MAX));
    EXPECT_EQ(map->NextFrozenAtOrAfter(0), 2u);
    EXPECT_EQ(map->NextFrozenAtOrAfter(3), 5u);
    EXPECT_EQ(map->NextFrozenAtOrAfter(6), map->block_count());
    EXPECT_EQ(map->FrozenCount(), 2u);
}

TEST_F(FreezeMapFiles, TheMapSurvivesSaveAndLoadAndAMissingFileMeansNothingFrozen) {
    {
        auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
        EXPECT_TRUE(map->Load()) << "no .frz yet: nothing frozen, not an error";
        map->SetFrozen(1, 777, 4);
        map->SetFrozen(6, 888, 9);
        ASSERT_TRUE(map->Save());
        ASSERT_TRUE(fs::exists(FreezeMap::FrzPath(path)));
    }
    FreezeRegistry::Instance().Clear();
    auto again = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    ASSERT_TRUE(again->Load());
    EXPECT_TRUE(again->IsFrozen(1));
    EXPECT_TRUE(again->IsFrozen(6));
    EXPECT_FALSE(again->IsFrozen(2));
    EXPECT_EQ(again->FrozenLength(6), 888u);
    EXPECT_EQ(again->Sequence(6), 9u);
    EXPECT_TRUE(FreezeRegistry::Any());
}

TEST_F(FreezeMapFiles, ALoadOverAMapInUseReplacesItsState) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    map->SetFrozen(1, 777, 4);
    ASSERT_TRUE(map->Save());
    map->SetRaw(1, 5);
    map->SetFrozen(3, 900, 6);
    ASSERT_TRUE(map->Load());
    EXPECT_TRUE(map->IsFrozen(1));
    EXPECT_FALSE(map->IsFrozen(3)) << "a block the .frz does not list is raw";
    EXPECT_EQ(map->FrozenCount(), 1u);
    map->SetRaw(1, 6);
    EXPECT_FALSE(FreezeRegistry::Any()) << "the gate counts exactly what the maps hold";
}

TEST_F(FreezeMapFiles, TheMarkerAppearsWithTheFirstSavedFrozenBlockAndStaysWhenEverythingIsThawed) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    ASSERT_TRUE(map->Save());
    EXPECT_FALSE(fs::exists(FreezeMap::MarkerPath(path))) << "nothing frozen yet: no marker, no .frz";
    map->SetFrozen(1, 777, 1);
    ASSERT_TRUE(map->Save());
    EXPECT_TRUE(fs::exists(FreezeMap::MarkerPath(path)));
    EXPECT_EQ(fs::path(FreezeMap::MarkerPath(path)).parent_path(), fs::path(path).parent_path());
    EXPECT_TRUE(FreezeMap::FrzExists(path));
    map->SetRaw(1, 2);
    ASSERT_TRUE(map->Save());
    EXPECT_FALSE(FreezeMap::FrzExists(path)) << "nothing frozen: no .frz";
    EXPECT_TRUE(fs::exists(FreezeMap::MarkerPath(path))) << "the marker is sticky: this database may have been frozen";
    EXPECT_EQ(FreezeMap::MarkerPath("2023.XSTORE"), "frozen.marker") << "a bare file name keeps its marker next to it, not in /";
}

TEST_F(FreezeMapFiles, AMapThatHoldsFrozenBlocksIsNeverReplaced) {
    auto first = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    first->SetFrozen(2, 100, 1);
    auto again = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40001);   // a caller disagreeing about the size
    EXPECT_EQ(again, first);
    EXPECT_TRUE(again->IsFrozen(2));
    first->SetRaw(2, 2);
    auto resized = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40001);
    EXPECT_NE(resized, first) << "with nothing frozen a map for another size replaces it";
    EXPECT_TRUE(first->retired());
    EXPECT_FALSE(resized->retired());
}

TEST_F(FreezeMapFiles, AMapIsNotReplacedWhileAnOperationHoldsIt) {
    auto first = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    {
        std::lock_guard op(first->op_mutex());   // a freeze in progress may be about to SetFrozen on it
        std::shared_ptr<FreezeMap> got;
        std::thread([&] { got = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40001); }).join();   // another thread: try_lock by the owner is UB
        EXPECT_EQ(got, first);
        EXPECT_FALSE(first->retired());
    }
    EXPECT_NE(FreezeRegistry::Instance().GetOrCreate(path, 1408, 40001), first);
    EXPECT_TRUE(first->retired()) << "an operation that took the map before the swap must see it retired once it holds op_mutex";
}

TEST_F(FreezeMapFiles, FileRowCountIsTheOnePlaceTotalRowsComesFrom) {
    std::ofstream(path, std::ios::binary | std::ios::trunc).write(std::string(1408 * 7 + 5, 'x').data(), static_cast<std::streamsize>(1408 * 7 + 5));
    EXPECT_EQ(FileRowCount(path, 1408), 7u);
    EXPECT_EQ(FileRowCount(path + ".missing", 1408), 0u);
}

TEST_F(FreezeMapFiles, ACorruptFrzFileIsReportedSoTheCallerCanRebuild) {
    {
        auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
        map->SetFrozen(1, 777, 4);
        ASSERT_TRUE(map->Save());
    }
    FreezeRegistry::Instance().Clear();
    {
        std::fstream f(FreezeMap::FrzPath(path), std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(30);
        f.put('\x42');
    }
    auto again = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    EXPECT_FALSE(again->Load());
    EXPECT_FALSE(FreezeRegistry::Any()) << "a failed load leaves nothing half-loaded";
}

TEST_F(FreezeMapFiles, AFrzEntryWithAnImpossibleImageOrBlockIsRejected) {
    const Geometry g = Geometry::For(1408);
    const uint32_t block_bytes = static_cast<uint32_t>(g.ByteLength(1));
    const uint64_t block_count = g.BlockCountForRows(40000);
    TestFrzHeader header;
    header.count = 1;
    WriteFrz(path, header, {{1, 4, 64, 0}});
    ASSERT_TRUE(FreshLoad()) << "control: the crafted file is valid, so the rejections below are about the bounds";
    EXPECT_EQ(FreezeRegistry::Instance().Find(path)->FrozenLength(1), 64u);
    for (const TestFrzEntry bad : {TestFrzEntry{1, 4, 0, 0}, TestFrzEntry{1, 4, 63, 0}, TestFrzEntry{1, 4, block_bytes + 1, 0},
                                   TestFrzEntry{1, 4, UINT32_MAX, 0}, TestFrzEntry{block_count, 4, 100, 0}, TestFrzEntry{UINT64_MAX, 4, 100, 0},
                                   TestFrzEntry{block_count - 1, 4, 100, 0} /* the last, partial block: not freezable */}) {
        WriteFrz(path, header, {bad});
        EXPECT_FALSE(FreshLoad()) << "block " << bad.block << " image_length " << bad.image_length;
        EXPECT_FALSE(FreezeRegistry::Any());
    }
}

TEST_F(FreezeMapFiles, AFrzWithEntriesOutOfOrderOrRepeatedIsRejected) {
    EXPECT_FALSE(Geometry::For(1408).Freezable(Geometry::For(1408).BlockCountForRows(40000) - 1, 40000)) << "premise of the partial-block case above";
    TestFrzHeader header;
    header.count = 2;
    WriteFrz(path, header, {{1, 4, 100, 0}, {6, 4, 100, 0}});
    ASSERT_TRUE(FreshLoad()) << "control";
    WriteFrz(path, header, {{6, 4, 100, 0}, {1, 4, 100, 0}});
    EXPECT_FALSE(FreshLoad()) << "descending";
    WriteFrz(path, header, {{1, 4, 100, 0}, {1, 5, 200, 0}});
    EXPECT_FALSE(FreshLoad()) << "repeated";
    EXPECT_FALSE(FreezeRegistry::Any());
}

TEST_F(FreezeMapFiles, AFrzWhoseEntriesChangedAfterItsCrcIsRejected) {
    {
        auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
        map->SetFrozen(1, 777, 4);
        ASSERT_TRUE(map->Save());
    }
    {
        std::fstream f(FreezeMap::FrzPath(path), std::ios::in | std::ios::out | std::ios::binary);
        f.seekp(40 + 8);   // the entry's sequence: every bound still holds, only the CRC can catch it
        f.put('\x05');
    }
    EXPECT_FALSE(FreshLoad());
    EXPECT_FALSE(FreezeRegistry::Any());
}

TEST_F(FreezeMapFiles, AnImageAsLongAsItsBlockSurvivesSaveAndLoad) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    const uint32_t whole = static_cast<uint32_t>(map->geometry().ByteLength(1));
    map->SetFrozen(1, whole, 3);
    ASSERT_TRUE(map->Save());
    ASSERT_TRUE(FreshLoad());
    EXPECT_EQ(FreezeRegistry::Instance().Find(path)->FrozenLength(1), whole);
}

TEST_F(FreezeMapFiles, TheMarkerAndTheFrzCanBeManagedOnTheirOwn) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    ASSERT_TRUE(map->EnsureMarker());
    EXPECT_TRUE(fs::exists(FreezeMap::MarkerPath(path)));
    EXPECT_TRUE(map->EnsureMarker());
    EXPECT_TRUE(map->RemoveFrz()) << "no .frz: nothing to remove is success";
    map->SetFrozen(1, 777, 1);
    ASSERT_TRUE(map->Save());
    ASSERT_TRUE(FreezeMap::FrzExists(path));
    EXPECT_TRUE(map->RemoveFrz());
    EXPECT_FALSE(FreezeMap::FrzExists(path));
    EXPECT_TRUE(map->IsFrozen(1)) << "removing the file does not change the in-memory state";

    const std::string nowhere = (fs::current_path() / "missing" / "2023.XSTORE").string();
    auto lost = FreezeRegistry::Instance().GetOrCreate(nowhere, 1408, 40000);
    EXPECT_FALSE(lost->EnsureMarker());
    lost->SetFrozen(1, 777, 1);
    EXPECT_FALSE(lost->Save()) << "no .frz without its marker";
    EXPECT_FALSE(fs::exists(FreezeMap::FrzPath(nowhere)));
}

TEST_F(FreezeMapFiles, ARemovedFrzIsRememberedUntilTheNextSave) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    EXPECT_FALSE(map->frz_removed()) << "nothing is known at first";
    map->SetFrozen(1, 777, 1);
    ASSERT_TRUE(map->Save());
    ASSERT_TRUE(map->RemoveFrz());
    EXPECT_TRUE(map->frz_removed());
    ASSERT_TRUE(map->Save());
    EXPECT_FALSE(map->frz_removed());
    map->SetRaw(1, 2);
    ASSERT_TRUE(map->Save());   // nothing frozen: Save removes the file
    EXPECT_TRUE(map->frz_removed());
}

TEST_F(FreezeMapFiles, AZeroRowLengthMakesAnEmptyMap) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 0, 40000);
    EXPECT_EQ(map->block_count(), 0u);
    map->SetFrozen(0, 100, 1);
    EXPECT_FALSE(FreezeRegistry::Any());
    EXPECT_FALSE(map->AnyFrozenInBytes(0, 1000));
    const int fd = open(path.c_str(), O_RDONLY);
    ASSERT_GE(fd, 0);
    EXPECT_TRUE(map->RebuildFromBlocks(fd));
    close(fd);
    EXPECT_TRUE(map->Load());
}

TEST_F(FreezeMapFiles, DropWaitsForAnOperationInFlightBeforeRetiringTheMap) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    std::atomic<bool> dropped{false};
    std::thread dropper;
    {
        std::lock_guard op(map->op_mutex());   // a freeze in flight
        dropper = std::thread([&] {
            FreezeRegistry::Instance().Drop(path);
            dropped.store(true);
        });
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        EXPECT_FALSE(dropped.load()) << "Drop must wait for the operation";
        EXPECT_FALSE(map->retired()) << "the operation in flight still sees a live map";
        EXPECT_EQ(FreezeRegistry::Instance().Find(path), nullptr) << "already gone from the registry: nobody new gets it";
        auto fresh = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
        EXPECT_NE(fresh, map) << "a GetOrCreate during the wait never hands out the map being retired";
    }
    dropper.join();
    EXPECT_TRUE(dropped.load());
    EXPECT_TRUE(map->retired());
}

TEST_F(FreezeMapFiles, AFrzWhoseCountWrapsTheSizeCheckIsRejectedWithoutAllocating) {
    TestFrzHeader header;
    header.count = (uint64_t{1} << 61) + 1;   // count * 24 wraps to 24: the file size of one entry
    WriteFrz(path, header, {{1, 4, 100, 0}});
    EXPECT_FALSE(FreshLoad());
    EXPECT_FALSE(FreezeRegistry::Any());
}

TEST_F(FreezeMapFiles, AFrzOfAnotherFileSizeIsRejected) {
    TestFrzHeader header;
    header.total_rows = 40001;
    header.count = 1;
    WriteFrz(path, header, {{1, 4, 100, 0}});
    EXPECT_FALSE(FreshLoad(40000));
    EXPECT_FALSE(FreezeRegistry::Any());
}

// A year file that grew after its map was saved (a late write extended it) still loads: its frozen blocks are inside the old size, the new tail is raw.
TEST_F(FreezeMapFiles, AFrzOfASmallerFileLoadsWhenTheFileGrew) {
    {
        auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
        map->SetFrozen(1, 777, 4);
        ASSERT_TRUE(map->Save());
    }
    FreezeRegistry::Instance().Clear();
    auto grown = FreezeRegistry::Instance().GetOrCreate(path, 1408, 80000);
    ASSERT_TRUE(grown->Load());
    EXPECT_TRUE(grown->IsFrozen(1));
    EXPECT_FALSE(grown->IsFrozen(grown->block_count() - 1)) << "the new tail is raw";
    EXPECT_GT(grown->block_count(), 40000u / grown->geometry().rows_per_part);
}

TEST_F(FreezeMapFiles, RebuildFromBlocksFindsTheImagesInTheDataFile) {
    const Geometry g = Geometry::For(1408);
    const uint64_t rows = g.rows_per_zone_block * 2;
    const int fd = open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, static_cast<off_t>(rows * 1408)), 0);
    std::string raw(g.ByteLength(4), '\x01');
    std::string image;
    ASSERT_TRUE(EncodeBlock(Method::kZstdRows, raw.data(), static_cast<uint32_t>(raw.size()), static_cast<uint32_t>(g.RowCount(4)), 11, nullptr, image));
    ASSERT_EQ(pwrite(fd, image.data(), image.size(), static_cast<off_t>(g.ByteOffset(4))), static_cast<ssize_t>(image.size()));
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, rows);
    ASSERT_TRUE(map->RebuildFromBlocks(fd));
    close(fd);
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(map->FrozenLength(4), image.size());
    EXPECT_EQ(map->Sequence(4), 11u);
    EXPECT_EQ(map->FrozenCount(), 1u);
}

// A codec the rebuild refused would leave the block listed as damaged: frozen, but with the block's length instead of the image's.
TEST_F(FreezeMapFiles, RebuildFromBlocksAcceptsAByteShuffleImage) {
    const Geometry g = Geometry::For(1408);
    const uint64_t rows = g.rows_per_zone_block * 2;
    const int fd = open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, static_cast<off_t>(rows * 1408)), 0);
    std::string raw(g.ByteLength(4), '\x01');
    std::string image;
    ASSERT_TRUE(EncodeBlock(Method::kShuffle, raw.data(), static_cast<uint32_t>(raw.size()), static_cast<uint32_t>(g.RowCount(4)), 11, nullptr, image));
    ASSERT_LT(image.size(), g.ByteLength(4));
    ASSERT_EQ(pwrite(fd, image.data(), image.size(), static_cast<off_t>(g.ByteOffset(4))), static_cast<ssize_t>(image.size()));
    std::filesystem::remove(FreezeMap::FrzPath(path));
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, rows);
    ASSERT_TRUE(map->RebuildFromBlocks(fd));
    close(fd);
    EXPECT_TRUE(map->IsFrozen(4));
    EXPECT_EQ(map->FrozenLength(4), image.size());
    EXPECT_EQ(map->Sequence(4), 11u);
    EXPECT_EQ(map->FrozenCount(), 1u);
}

TEST_F(FreezeMapFiles, RebuildTreatsAnImpossibleHeaderAsADamagedFrozenBlock) {
    const Geometry g = Geometry::For(1408);
    const uint64_t rows = g.rows_per_zone_block * ((10 + Geometry::PARTS - 1) / Geometry::PARTS);   // the cases below use blocks 1 to 9
    const int fd = open(path.c_str(), O_RDWR);
    ASSERT_GE(fd, 0);
    ASSERT_EQ(ftruncate(fd, static_cast<off_t>(rows * 1408)), 0);
    // A real image of each block, one header field broken, and the CRC recomputed so only the plausibility check can catch it.
    const auto write_image = [&](uint64_t block, const std::function<void(BlockHeader &)> &mutate) {
        std::string raw(g.ByteLength(block), '\x01');
        std::string image;
        ASSERT_TRUE(EncodeBlock(Method::kZstdRows, raw.data(), static_cast<uint32_t>(raw.size()), static_cast<uint32_t>(g.RowCount(block)), 7, nullptr, image));
        BlockHeader header;
        std::memcpy(&header, image.data(), sizeof header);
        const size_t payload = image.size() - BLOCK_HEADER_BYTES;
        mutate(header);
        header.crc = 0;
        uint32_t crc = Crc32cInit();
        crc = Crc32cUpdate(crc, &header, sizeof header);
        crc = Crc32cUpdate(crc, image.data() + BLOCK_HEADER_BYTES, payload);
        header.crc = Crc32cFinal(crc);
        std::memcpy(image.data(), &header, sizeof header);
        ASSERT_EQ(pwrite(fd, image.data(), image.size(), static_cast<off_t>(g.ByteOffset(block))), static_cast<ssize_t>(image.size()));
    };
    struct Case {
        uint64_t block;
        const char *what;
        std::function<void(BlockHeader &)> mutate;
        bool decodable;   // whether the decoder alone would still accept the bytes as a whole-block image
    };
    const std::vector<Case> cases = {
        {1, "version", [](BlockHeader &h) { h.version = BlockVersionOf(h.codec) + 1; }, false},
        {2, "codec", [](BlockHeader &h) { h.codec = 9; }, false},
        {3, "flags", [](BlockHeader &h) { h.flags = 0x80; }, false},
        {4, "raw_length", [](BlockHeader &h) { h.raw_length -= 1408; }, false},
        {5, "image one byte past the block", [&](BlockHeader &h) { h.compressed_length = static_cast<uint32_t>(g.ByteLength(5) - BLOCK_HEADER_BYTES + 1); }, false},
        {6, "64 + compressed_length wraps in 32 bits", [](BlockHeader &h) { h.compressed_length = UINT32_MAX - 15; }, false},
        // The payload and raw length are intact here; it is the row count that is wrong, which the decoder refuses too.
        {8, "row_count", [](BlockHeader &h) { h.row_count += 1; }, false},
    };
    for (const Case &c : cases) write_image(c.block, c.mutate);
    write_image(9, [](BlockHeader &) {});   // control: a plausible image
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, rows);
    ASSERT_TRUE(map->RebuildFromBlocks(fd));
    for (const Case &c : cases) {
        EXPECT_TRUE(map->IsFrozen(c.block)) << c.what;
        EXPECT_EQ(map->FrozenLength(c.block), g.ByteLength(c.block)) << c.what;
        std::string bytes(g.ByteLength(c.block), '\0');
        ASSERT_EQ(pread(fd, bytes.data(), bytes.size(), static_cast<off_t>(g.ByteOffset(c.block))), static_cast<ssize_t>(bytes.size()));
        std::string out(g.ByteLength(c.block), '\0');
        const DecodeStatus status = DecodeBlock(bytes.data(), map->FrozenLength(c.block), static_cast<uint32_t>(g.ByteLength(c.block)), static_cast<uint32_t>(g.RowCount(c.block)), out.data());
        if (!c.decodable) {
            EXPECT_EQ(status, DecodeStatus::kCorrupt) << c.what;
        }
    }
    EXPECT_TRUE(map->IsFrozen(9));
    EXPECT_LT(map->FrozenLength(9), g.ByteLength(9)) << "a plausible image keeps its own length";
    EXPECT_EQ(map->FrozenCount(), cases.size() + 1);
    close(fd);
}

TEST_F(FreezeMapFiles, AFailedRebuildLeavesTheMapAsItWas) {
    auto map = FreezeRegistry::Instance().GetOrCreate(path, 1408, 40000);
    map->SetFrozen(2, 100, 1);
    EXPECT_FALSE(map->RebuildFromBlocks(-1));
    EXPECT_TRUE(map->IsFrozen(2));
    EXPECT_EQ(map->FrozenCount(), 1u);
    EXPECT_TRUE(FreezeRegistry::Any()) << "the gate never drops to 0 while a map holds a frozen block";
}

}  // namespace
