// Every kind of write into a frozen block thaws it first, and the database then equals the raw one that got the same writes (cold-block compression
// Task 6). A failed file refuses its writers, and a write racing a freeze/thaw loop never loses a row.
#include <gtest/gtest.h>

#include <fcntl.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <filesystem>
#include <map>
#include <mutex>
#include <new>
#include <set>
#include <string>
#include <thread>

#include "include/XStore/XStore_WalCheckpoint.h"
#include "include/XStore/XStore_WalRing.h"
#include "XStoreFrozenTestSupport.h"
#include "include/XStore/XStore_Tunables.h"

using namespace xstore_frozen_test;

namespace {
// A row past the fixture's data, in a freeze block that holds no row (45000 with 8 parts).
constexpr uint64_t PAST_DATA = ROW_COUNT + 5000;

class XStoreFrozenWriteTest : public XStoreFrozenFixture {
protected:
    static constexpr const char *DBS[2] = {"RAWDB", "FROZENDB"};

    void TearDown() override {
        walring::PauseWriterForTests(0);
        walring::Checkpointer::Instance().ClearPoisonForTests();
        XStoreFrozenFixture::TearDown();
    }

    // The bytes of the year file that hold the fixture's rows (the file itself is a whole sparse year).
    std::string DataBytes(const char *db) const {
        std::string bytes(ROW_COUNT * ROW_LENGTH, '\0');
        const int fd = open(YearFile(db).c_str(), O_RDONLY);
        EXPECT_GE(fd, 0);
        const uint64_t first = (T0 - static_cast<unsigned long long>(TimeStruct(static_cast<std::time_t>(T0), XStore_Proto::SECOND).first_epoch)) * ROW_LENGTH;
        size_t done = 0;
        while (done < bytes.size()) {
            const ssize_t n = pread(fd, bytes.data() + done, bytes.size() - done, static_cast<off_t>(first + done));
            if (n <= 0) break;
            done += static_cast<size_t>(n);
        }
        close(fd);
        return bytes;
    }

    // A range reply has one entry per row slot: an absent row's entry carries no data.
    static uint64_t LiveRows(const XStore_Proto::RangeQuery_REP &reply) {
        uint64_t live = 0;
        for (const auto &entry : reply.queryresponse()) live += entry.data().fielddata_size() > 0;
        return live;
    }

    static uint64_t RingHeads() {
        uint64_t total = 0;
        for (const auto &ring : walring::AllRings()) total += ring->HeadLsn();
        return total;
    }

    bool BlockFrozen(uint64_t row) const {
        const auto map = xstore::frozen::MapFor(YearFile("FROZENDB"));
        const uint64_t first_epoch = static_cast<unsigned long long>(TimeStruct(static_cast<std::time_t>(T0), XStore_Proto::SECOND).first_epoch);
        return map && map->IsFrozen(map->geometry().BlockOfRow(T0 - first_epoch + row));
    }

    // After the restart of a fail-stopped file: start-up redid its journal and the year is usable. (A start-up that skipped the year would still answer
    // the one replayed row: replay would have written it raw over the image.)
    void ExpectJournalRedone() const {
        EXPECT_EQ(std::filesystem::file_size(DbDir("FROZENDB") / "2020.fjr"), 0u);
        const auto map = xstore::frozen::MapFor(YearFile("FROZENDB"));
        EXPECT_TRUE(map && !map->failed());
    }

    static void ThrowBadAllocOnceAt(xstore::frozen::Step at) {
        xstore::frozen::SetStepHookForTests([at, thrown = std::make_shared<std::atomic<bool>>(false)](xstore::frozen::Step step) {
            if (step == at && !thrown->exchange(true)) throw std::bad_alloc();
        });
    }
};

TEST_F(XStoreFrozenWriteTest, AnInsertIntoAFrozenBlockThawsItAndEqualsTheRawDatabase) {
    FreezeFrozenDb();
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    for (const char *db : DBS) {
        XStore_Proto::UnaryInsert_REP rep;
        store->UnaryInsert(T0 + 5000, MakeRow({FDouble(-1.0), FUInt64(99), FBytes("changed!!")}), db, &rep, XStore_Proto::SYNC);
        ASSERT_NE(rep.insertstatus().find("[INFO]"), std::string::npos) << rep.insertstatus();
    }
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before - 1) << "exactly the touched block was thawed";
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenWriteTest, ABatchOfScatteredInsertsAcrossFrozenBlocksEqualsTheRawDatabase) {
    FreezeFrozenDb();
    for (const char *db : DBS) {
        XStore_Proto::BatchInsert_REQ req;
        req.set_dbname(db);
        req.set_durabilitymode(XStore_Proto::SYNC);
        for (uint64_t i = 0; i < 60; ++i) {
            auto *entry = req.add_batchinsert_data();
            entry->set_timestamp(T0 + i * 661);
            *entry->mutable_data() = MakeRow({FDouble(-5.0 - static_cast<double>(i)), FUInt64(7), FBytes("batch")});
        }
        XStore_Proto::BatchInsert_REP rep;
        store->BatchInsert(&req, &rep);
        // Not "Inserted": the partial-failure messages start with it too.
        ASSERT_NE(rep.insertstatus().find("[INFO]"), std::string::npos) << rep.insertstatus();
    }
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenWriteTest, AnInsertIntoABlockThatWasNeverFrozenThawsNothing) {
    FreezeFrozenDb();
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    XStore_Proto::UnaryInsert_REP rep;
    store->UnaryInsert(T0 + PAST_DATA, MakeRow({FDouble(1.0)}), "FROZENDB", &rep, XStore_Proto::SYNC);   // a freeze block that holds no row: never frozen
    ASSERT_NE(rep.insertstatus().find("[INFO]"), std::string::npos) << rep.insertstatus();
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before);
}

TEST_F(XStoreFrozenWriteTest, UnaryDeleteInAFrozenBlockEqualsTheRawDatabase) {
    FreezeFrozenDb();
    for (const char *db : DBS) {
        const XStore_Proto::UnaryDelete_REP rep = store->UnaryDelete(T0 + 777, db);
        ASSERT_NE(rep.deletestatus().find("[INFO]"), std::string::npos) << rep.deletestatus();
    }
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenWriteTest, BatchDeleteAcrossFrozenBlocksEqualsTheRawDatabase) {
    FreezeFrozenDb();
    for (const char *db : DBS) {
        XStore_Proto::BatchDelete_REQ req;
        req.set_dbname(db);
        for (uint64_t i = 0; i < 40; ++i) req.add_timestamp(T0 + i * 997);
        const XStore_Proto::BatchDelete_REP rep = store->BatchDelete(&req);
        ASSERT_NE(rep.deletestatus().find("[INFO]"), std::string::npos) << rep.deletestatus();
    }
    ExpectAllProbesEqual();
}

TEST_F(XStoreFrozenWriteTest, RangeDeleteOverFrozenBlocksEqualsTheRawDatabase) {
    FreezeFrozenDb();
    for (const char *db : DBS) {
        const XStore_Proto::RangeDelete_REP rep = store->RangeDelete(T0 + 3000, T0 + 21000, db);
        ASSERT_NE(rep.deletestatus().find("[INFO]"), std::string::npos) << rep.deletestatus();
    }
    ExpectAllProbesEqual();
}

// F8: the thaw a write triggers keeps the year sparse. Block 19 ends in 960 rows that were never written (rows 38912-40959 with 8 parts): after the write thaws
// it (and the command thaws the rest), FROZENDB takes no more disk than RAWDB, which got the same write.
TEST_F(XStoreFrozenWriteTest, AYearStaysSparseAfterAWriteThawsABlock) {
    FreezeFrozenDb();
    for (const char *db : DBS) {
        XStore_Proto::UnaryInsert_REP rep;
        store->UnaryInsert(T0 + 19 * FREEZE_BLOCK_ROWS + 88, MakeRow({FDouble(-2.0), FUInt64(1), FBytes("sparse")}), db, &rep, XStore_Proto::SYNC);
        ASSERT_NE(rep.insertstatus().find("[INFO]"), std::string::npos) << rep.insertstatus();
    }
    (void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), 0u);
    EXPECT_LE(DiskBytes("FROZENDB"), DiskBytes("RAWDB"));
    EXPECT_TRUE(DataBytes("FROZENDB") == DataBytes("RAWDB"));
}

// D1 / F4: a file whose freeze fail-stopped refuses every writer under the writer's lock (WAL apply, unary, batch and range delete), and nothing of
// its bytes changes.
TEST_F(XStoreFrozenWriteTest, AFailedFileRefusesEveryWriterAndKeepsItsBytes) {
    xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint point) { return point == xstore::frozen::FaultPoint::kJournalSync; });
    (void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/false, 0);
    xstore::frozen::SetFaultHookForTests({});
    const auto map = xstore::frozen::MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map && map->failed());
    const std::string before = DataBytes("FROZENDB");

    // BYPASS: the WAL apply on the request thread (no ring record is left behind; the ring paths call the same ApplyWalRecord).
    XStore_Proto::UnaryInsert_REP insert;
    store->UnaryInsert(T0 + 5000, MakeRow({FDouble(-1.0)}), "FROZENDB", &insert, XStore_Proto::BYPASS);
    EXPECT_NE(insert.insertstatus().find("[ERROR]"), std::string::npos) << insert.insertstatus();
    // SYNC: through the ring. The record is durable there, its apply is refused, and no checkpoint may pass it.
    const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
    const uint64_t heads = RingHeads();
    const std::string sync = SyncInsert(5000, -1.0);
    EXPECT_NE(sync.find("[ERROR]"), std::string::npos) << sync;
    EXPECT_GT(RingHeads(), heads) << "the refused record is in the ring";
    EXPECT_FALSE(walring::Checkpointer::Instance().RunCycle());
    EXPECT_EQ(RingCheckpoints(), checkpoints);
    const XStore_Proto::UnaryDelete_REP unary = store->UnaryDelete(T0 + 777, "FROZENDB");
    EXPECT_NE(unary.deletestatus().find("[ERROR]"), std::string::npos) << unary.deletestatus();
    // A refusal names the file, never the server's directories.
    EXPECT_NE(unary.deletestatus().find("write to 2020.XSTORE refused"), std::string::npos) << unary.deletestatus();
    EXPECT_EQ(unary.deletestatus().find(store->data_store_dir), std::string::npos) << unary.deletestatus();
    XStore_Proto::BatchDelete_REQ req;
    req.set_dbname("FROZENDB");
    for (uint64_t i = 0; i < 4; ++i) req.add_timestamp(T0 + i * 997);
    const XStore_Proto::BatchDelete_REP batch = store->BatchDelete(&req);
    EXPECT_NE(batch.deletestatus().find("4 item(s) could not be deleted"), std::string::npos) << batch.deletestatus();
    const XStore_Proto::RangeDelete_REP range = store->RangeDelete(T0 + 3000, T0 + 3999, "FROZENDB");
    EXPECT_NE(range.deletestatus().find("1000 item(s) could not be deleted"), std::string::npos) << range.deletestatus();

    EXPECT_TRUE(DataBytes("FROZENDB") == before) << "a refused writer wrote nothing";
}

// Writers, readers and a freeze/thaw loop all at once on one database. Every read must return either the row the database started with or a row a
// writer put there (never a damaged or absent one, which is what a block read as raw while frozen would give), and in the end every written row holds
// the last value written to it.
TEST_F(XStoreFrozenWriteTest, WritersAndReadersRacingAFreezeStayConsistent) {
    std::atomic<bool> stop{false};
    std::atomic<int> failures{0};
    std::mutex model_mutex;   // the writer's model, read after the threads stop
    std::map<uint64_t, double> written;   // row -> the value of its first column the writer put there last

    // The fixture leaves holes at i % 997 == 13; the writer may fill some of them, so the range's row count lies between these.
    uint64_t live_in_range = 0;
    for (uint64_t i = 5000; i <= 9000; ++i) live_in_range += i % 997 != 13;

    std::atomic<uint64_t> frozen_changes{0};
    std::thread freezer([&] {
        bool thaw = false;
        while (!stop) {
            const auto rep = store->FreezeDatabase("FROZENDB", 0, thaw, 0);
            if (!thaw) frozen_changes += rep.blockschanged();
            thaw = !thaw;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    });
    std::thread writer([&] {
        for (uint64_t n = 0; !stop; ++n) {
            const uint64_t i = (n * 1237) % ROW_COUNT;
            const double value = 1000.0 + static_cast<double>(n);
            XStore_Proto::UnaryInsert_REP rep;
            store->UnaryInsert(T0 + i, MakeRow({FDouble(value), FUInt64(i), FBytes("race")}), "FROZENDB", &rep, XStore_Proto::SYNC);
            if (rep.insertstatus().find("[INFO]") == std::string::npos) ++failures;
            std::lock_guard<std::mutex> lock(model_mutex);
            written[i] = value;
        }
    });
    std::thread reader([&] {
        for (uint64_t n = 0; !stop; ++n) {
            const uint64_t i = (n * 7919) % ROW_COUNT;
            XStore_Proto::UnaryQuery_REP rep;
            store->UnaryQuery(T0 + i, "FROZENDB", &rep);
            if (rep.data().fielddata_size() == 0) {
                if (i % 997 != 13) ++failures;   // a live row read as absent
            } else {
                const double first = rep.data().fielddata(0).doubledata();
                const bool original = first == static_cast<double>(i % 100);
                const bool by_writer = first >= 1000.0;
                if (!original && !by_writer) ++failures;
            }
            if (n % 50 == 0) {
                const auto reply = RangeQuery(*store, T0 + 5000, T0 + 9000, "FROZENDB");
                const uint64_t got = LiveRows(reply);
                if (got < live_in_range || got > 4001) ++failures;
            }
        }
    });
    std::this_thread::sleep_for(std::chrono::seconds(5));
    stop = true;
    freezer.join();
    writer.join();
    reader.join();
    EXPECT_EQ(failures.load(), 0);
    EXPECT_FALSE(written.empty());
    EXPECT_GT(frozen_changes.load(), 0u) << "the loop froze blocks under the writer and the reader";

    (void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    for (const auto &[row, value] : written) {
        XStore_Proto::UnaryQuery_REP rep;
        store->UnaryQuery(T0 + row, "FROZENDB", &rep);
        ASSERT_GT(rep.data().fielddata_size(), 0) << "row " << row;
        EXPECT_EQ(rep.data().fielddata(0).doubledata(), value) << "row " << row;
    }
}

// D1: a thaw that runs out of memory after its journal record is durable fails the file and poisons the checkpointer before the writer's record
// is refused, so the ring keeps that record and the next start applies it.
TEST_F(XStoreFrozenWriteTest, OutOfMemoryAfterAThawsJournalRecordKeepsTheRowInTheRingForTheNextStart) {
    FreezeFrozenDb();
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
    ThrowBadAllocOnceAt(xstore::frozen::Step::kJournalWritten);
    const std::string status = SyncInsert(5000, -1.0);
    xstore::frozen::SetStepHookForTests({});
    EXPECT_NE(status.find("[ERROR]"), std::string::npos) << status;
    const auto map = xstore::frozen::MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map);
    EXPECT_TRUE(map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    EXPECT_FALSE(walring::Checkpointer::Instance().RunCycle());
    EXPECT_EQ(RingCheckpoints(), checkpoints) << "the record was not trimmed";

    CrashAndRestartStore();
    ExpectJournalRedone();
    EXPECT_EQ(FirstColumn(5000), -1.0) << "the row of the refused apply was replayed";
}

TEST_F(XStoreFrozenWriteTest, OutOfMemoryAfterAFreezesJournalRecordKeepsLaterRowsInTheRingForTheNextStart) {
    ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
    const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
    ThrowBadAllocOnceAt(xstore::frozen::Step::kJournalWritten);
    EXPECT_NO_THROW((void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/false, 0));
    xstore::frozen::SetStepHookForTests({});
    const auto map = xstore::frozen::MapFor(YearFile("FROZENDB"));
    ASSERT_TRUE(map);
    EXPECT_TRUE(map->failed());
    EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
    const std::string status = SyncInsert(100, -1.0);   // a row of the block whose freeze is unfinished
    EXPECT_NE(status.find("[ERROR]"), std::string::npos) << status;
    EXPECT_FALSE(walring::Checkpointer::Instance().RunCycle());
    EXPECT_EQ(RingCheckpoints(), checkpoints);

    CrashAndRestartStore();
    ExpectJournalRedone();
    EXPECT_EQ(FirstColumn(100), -1.0) << "replayed into the block the redone freeze had compressed";
    EXPECT_EQ(FirstColumn(101), 1.0) << "its neighbours survived the redo and the thaw";
}

// D4 on the ring path: a thaw that fails cleanly fails its own record only. The writer thread goes on, the other record of the same batch applies.
TEST_F(XStoreFrozenWriteTest, AFailedThawFailsOneRingRecordAndNotTheRestOfItsBatch) {
    FreezeFrozenDb();
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    const uint64_t head_before_one = RingHeads();
    ASSERT_NE(SyncInsert(PAST_DATA, 1.0).find("[INFO]"), std::string::npos);
    const uint64_t one_record = RingHeads() - head_before_one;
    ASSERT_GT(one_record, 0u);

    std::atomic<uint64_t> head_at_thaw{0};
    xstore::frozen::SetFaultHookForTests([&](xstore::frozen::FaultPoint point) {
        if (point != xstore::frozen::FaultPoint::kJournalWrite) return false;
        head_at_thaw = RingHeads();
        return true;
    });
    const uint64_t head_before = RingHeads();
    walring::PauseWriterForTests(1);
    std::string refused;
    std::thread caller([&] { refused = SyncInsert(5000, -1.0); });   // a frozen block; the writer parks holding this record
    for (int i = 0; i < 5000 && !walring::WriterParkedForTests(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    const bool parked = walring::WriterParkedForTests();
    XStore_Proto::UnaryInsert_REP queued;   // queued behind it: the gather loop takes it into the same batch
    store->UnaryInsert(T0 + (PAST_DATA + 1), MakeRow({FDouble(7.0), FUInt64(1), FBytes("batch")}), "FROZENDB", &queued, XStore_Proto::ASYNC);
    walring::PauseWriterForTests(0);
    caller.join();
    ASSERT_TRUE(parked);
    EXPECT_NE(refused.find("[ERROR]"), std::string::npos) << refused;
    EXPECT_GE(head_at_thaw.load() - head_before, 2 * one_record) << "both records were in the batch whose first apply failed";
    ASSERT_NE(SyncInsert((PAST_DATA + 2), 8.0).find("[INFO]"), std::string::npos) << "the writer thread is alive";
    EXPECT_EQ(FirstColumn((PAST_DATA + 1)), 7.0);
    EXPECT_EQ(FirstColumn((PAST_DATA + 2)), 8.0);
    EXPECT_EQ(FirstColumn(5000), 0.0) << "the refused row was not written";
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before);
    EXPECT_FALSE(xstore::frozen::MapFor(YearFile("FROZENDB"))->failed());
    EXPECT_FALSE(walring::Checkpointer::Instance().Poisoned());
}

// Past the run cap a record locks its whole min-to-max span, but thaws only the blocks it writes.
TEST_F(XStoreFrozenWriteTest, ARecordPastTheRunCapThawsOnlyTheBlocksItWrites) {
    FreezeFrozenDb();
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    constexpr uint64_t BLOCK_ROWS = FREEZE_BLOCK_ROWS;
    std::vector<uint64_t> rows;
    for (const uint64_t block : {0u, 1u, 2u, 4u, 5u}) {
        for (uint64_t i = 0; i < BLOCK_ROWS; i += 2) rows.push_back(block * BLOCK_ROWS + i);
    }
    static_assert(5 * BLOCK_ROWS / 2 > XStoreTunables::WAL_APPLY_MAX_RUN_LOCKS, "the record must be past the cap");
    for (const char *db : DBS) {
        XStore_Proto::BatchInsert_REQ req;
        req.set_dbname(db);
        req.set_durabilitymode(XStore_Proto::SYNC);
        for (const uint64_t row : rows) {
            auto *entry = req.add_batchinsert_data();
            entry->set_timestamp(T0 + row);
            *entry->mutable_data() = MakeRow({FDouble(-3.0), FUInt64(row), FBytes("cap")});
        }
        XStore_Proto::BatchInsert_REP rep;
        store->BatchInsert(&req, &rep);
        ASSERT_NE(rep.insertstatus().find("[INFO]"), std::string::npos) << rep.insertstatus();
    }
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before - 5);
    EXPECT_TRUE(BlockFrozen(3 * BLOCK_ROWS)) << "the block in the gap is untouched";
    ExpectAllProbesEqual();
}

// BatchDelete locks one span per year (BATCH_DELETE_MAX_RUN_LOCKS): a block inside the span that loses no row stays frozen.
TEST_F(XStoreFrozenWriteTest, BatchDeleteThawsOnlyTheBlocksOfItsRowsInsideItsSpanLock) {
    FreezeFrozenDb();
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    static_assert(XStoreTunables::BATCH_DELETE_MAX_RUN_LOCKS == 1, "otherwise use more rows than the cap");
    for (const char *db : DBS) {
        XStore_Proto::BatchDelete_REQ req;
        req.set_dbname(db);
        req.add_timestamp(T0 + FREEZE_BLOCK_ROWS + 5);
        req.add_timestamp(T0 + 3 * FREEZE_BLOCK_ROWS + 5);
        const XStore_Proto::BatchDelete_REP rep = store->BatchDelete(&req);
        ASSERT_NE(rep.deletestatus().find("[INFO]"), std::string::npos) << rep.deletestatus();
    }
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before - 2);
    EXPECT_TRUE(BlockFrozen(2 * FREEZE_BLOCK_ROWS));
    ExpectAllProbesEqual();
}

// Batch and range deletes racing a freeze/thaw loop. Only odd rows are deleted: an even row must always read as it started, an odd one as it
// started or as absent, and at the end exactly the deleted rows are absent.
TEST_F(XStoreFrozenWriteTest, DeletesRacingAFreezeThawLoopRemoveExactlyTheirRows) {
    std::atomic<bool> stop{false};
    std::atomic<int> failures{0};
    std::atomic<uint64_t> frozen_changes{0};
    std::set<uint64_t> deleted;   // the deleter's, read after it stops
    const auto live = [](uint64_t i) { return i % 997 != 13; };

    std::thread freezer([&] {
        bool thaw = false;
        while (!stop) {
            const auto rep = store->FreezeDatabase("FROZENDB", 0, thaw, 0);
            if (!thaw) frozen_changes += rep.blockschanged();
            thaw = !thaw;
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
        }
    });
    std::thread deleter([&] {
        for (uint64_t n = 0; !stop; ++n) {
            const uint64_t start = ((n * 2473) % (ROW_COUNT - 4096)) | 1;   // odd
            XStore_Proto::BatchDelete_REQ req;
            req.set_dbname("FROZENDB");
            for (uint64_t k = 0; k < 8; ++k) {
                req.add_timestamp(T0 + start + k * 502);   // odd rows, several blocks apart
                deleted.insert(start + k * 502);
            }
            if (store->BatchDelete(&req).deletestatus().find("[INFO]") == std::string::npos) ++failures;
            // A range of one odd row: the byte-range lock, next to rows that must stay.
            const uint64_t single = ((n * 4099) % ROW_COUNT) | 1;
            if (store->RangeDelete(T0 + single, T0 + single, "FROZENDB").deletestatus().find("[INFO]") == std::string::npos) ++failures;
            deleted.insert(single);
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    });
    std::thread reader([&] {
        for (uint64_t n = 0; !stop; ++n) {
            const uint64_t i = (n * 7919) % ROW_COUNT;
            XStore_Proto::UnaryQuery_REP rep;
            store->UnaryQuery(T0 + i, "FROZENDB", &rep);
            if (rep.data().fielddata_size() == 0) {
                if (i % 2 == 0 && live(i)) ++failures;
            } else if (rep.data().fielddata(0).doubledata() != static_cast<double>(i % 100)) {
                ++failures;
            }
        }
    });
    std::this_thread::sleep_for(std::chrono::seconds(5));
    stop = true;
    freezer.join();
    deleter.join();
    reader.join();
    EXPECT_EQ(failures.load(), 0);
    EXPECT_FALSE(deleted.empty());
    EXPECT_GT(frozen_changes.load(), 0u) << "the loop froze blocks under the deletes";

    (void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);
    const auto reply = RangeQuery(*store, T0, T0 + ROW_COUNT - 1, "FROZENDB");
    uint64_t expected = 0;
    for (uint64_t i = 0; i < ROW_COUNT; ++i) expected += live(i) && !deleted.contains(i);
    EXPECT_EQ(LiveRows(reply), expected);
    for (const uint64_t i : deleted) {
        XStore_Proto::UnaryQuery_REP rep;
        store->UnaryQuery(T0 + i, "FROZENDB", &rep);
        ASSERT_EQ(rep.data().fielddata_size(), 0) << "deleted row " << i;
    }
}

// D1 against a checkpoint cycle already running: it found the checkpointer healthy, then a thaw fail-stopped and its writer's record was refused,
// and only then did the cycle take its snapshot. The snapshot covers the refused record; nothing was to be synced for it.
TEST_F(XStoreFrozenWriteTest, ACycleThatPassedThePoisonCheckBeforeAFailStopDoesNotCheckpointTheRefusedRecord) {
    FreezeFrozenDb();
    std::string status;
    {
        const ScopedCheckpointerPause pause;   // only this test's cycle runs
        ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
        const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
        walring::Checkpointer::Instance().SetBeforeSnapshotHookForTests([&] {
            ThrowBadAllocOnceAt(xstore::frozen::Step::kJournalWritten);
            status = SyncInsert(5000, -1.0);
        });
        const bool cycled = walring::Checkpointer::Instance().RunCycle();
        walring::Checkpointer::Instance().SetBeforeSnapshotHookForTests({});
        xstore::frozen::SetStepHookForTests({});
        EXPECT_FALSE(cycled);
        EXPECT_NE(status.find("[ERROR]"), std::string::npos) << status;
        EXPECT_TRUE(walring::Checkpointer::Instance().Poisoned());
        EXPECT_EQ(RingCheckpoints(), checkpoints) << "the checkpoint passed a refused record";
    }
    CrashAndRestartStore();
    ExpectJournalRedone();
    EXPECT_EQ(FirstColumn(5000), -1.0);
}

// D1's order inside the fail-stop: a writer of another block of the file waits for nothing the failing operation holds. Halfway through the
// fail-stop (its poison stored, the file not yet marked) such a writer and a whole cycle run: no record may be refused by a healthy checkpointer.
TEST_F(XStoreFrozenWriteTest, AWriterRunningDuringAFailStopCannotHaveItsRecordRefusedAndCheckpointed) {
    FreezeFrozenDb();
    std::string status;
    {
        const ScopedCheckpointerPause pause;
        ASSERT_TRUE(walring::Checkpointer::Instance().RunCycle());
        const std::map<std::string, uint64_t> checkpoints = RingCheckpoints();
        bool halfway = false;
        xstore::frozen::SetStepHookForTests([&](xstore::frozen::Step step) {
            if (step != xstore::frozen::Step::kPoisonStored || halfway) return;
            halfway = true;
            status = SyncInsert(PAST_DATA, -1.0);   // a block this thaw does not touch
            EXPECT_FALSE(walring::Checkpointer::Instance().RunCycle());
            EXPECT_EQ(RingCheckpoints(), checkpoints);
        });
        xstore::frozen::SetFaultHookForTests([](xstore::frozen::FaultPoint point) { return point == xstore::frozen::FaultPoint::kJournalSync; });
        (void)store->FreezeDatabase("FROZENDB", 0, /*thaw=*/true, 0);   // fail-stops on this thread, not on the WAL writer's
        xstore::frozen::SetFaultHookForTests({});
        xstore::frozen::SetStepHookForTests({});
        ASSERT_TRUE(halfway);
        EXPECT_FALSE(status.empty());
    }
    CrashAndRestartStore();
    ExpectJournalRedone();
    EXPECT_EQ(FirstColumn(PAST_DATA), -1.0) << "applied or replayed, never dropped";
}

TEST_F(XStoreFrozenWriteTest, AFreezeCallNeverChangesMoreThanMaxBlocksAndRepeatsFinishTheDatabase) {
    uint64_t total = 0;
    for (int call = 0; call < 1000; ++call) {
        const XStore_Proto::Freeze_REP rep = store->FreezeDatabase("FROZENDB", 0, /*thaw=*/false, 3);
        ASSERT_NE(rep.status().find("[INFO]"), std::string::npos) << rep.status();
        ASSERT_LE(rep.blockschanged(), 3u);
        total += rep.blockschanged();
        if (rep.blockschanged() < 3) break;
    }
    EXPECT_GT(total, XStoreTunables::FREEZE_BATCH_BLOCKS);
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), total);
    ExpectAllProbesEqual();
}

// Records gathered into one writer batch share their thaws: single rows in 18 frozen blocks cost two journal records (16 blocks each), not 18.
TEST_F(XStoreFrozenWriteTest, TheWriterThawsTheFrozenBlocksOfAGatheredBatchTogether) {
    FreezeFrozenDb();
    constexpr uint64_t BLOCKS = 18, BLOCK_ROWS = FREEZE_BLOCK_ROWS;
    static_assert(BLOCKS > XStoreTunables::FREEZE_BATCH_BLOCKS && BLOCKS <= 2 * XStoreTunables::FREEZE_BATCH_BLOCKS);
    for (uint64_t b = 0; b < BLOCKS; ++b) {
        ASSERT_TRUE(BlockFrozen(b * BLOCK_ROWS + 5)) << b;
    }
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    std::atomic<int> records{0};
    xstore::frozen::SetStepHookForTests([&](xstore::frozen::Step step) { records += step == xstore::frozen::Step::kJournalWritten; });
    walring::PauseWriterForTests(1);
    std::string first;
    std::thread caller([&] { first = SyncInsert(5, -2.0); });   // the writer parks holding this record
    for (int i = 0; i < 5000 && !walring::WriterParkedForTests(); ++i) std::this_thread::sleep_for(std::chrono::milliseconds(1));
    ASSERT_TRUE(walring::WriterParkedForTests());
    for (uint64_t b = 1; b < BLOCKS; ++b) {
        XStore_Proto::UnaryInsert_REP rep;   // queued behind it: the gather loop takes them into the same batch
        store->UnaryInsert(T0 + b * BLOCK_ROWS + 5, MakeRow({FDouble(-2.0), FUInt64((b * BLOCK_ROWS + 5) / 50), FBytes(std::string(8, 'b'))}),
                           "FROZENDB", &rep, XStore_Proto::ASYNC);
    }
    walring::PauseWriterForTests(0);
    caller.join();
    ASSERT_NE(first.find("[INFO]"), std::string::npos) << first;
    ASSERT_NE(SyncInsert(PAST_DATA, 1.0).find("[INFO]"), std::string::npos);   // applied after everything queued above
    xstore::frozen::SetStepHookForTests({});
    EXPECT_EQ(records.load(), 2);
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before - BLOCKS);
    for (uint64_t b = 0; b < BLOCKS; ++b) EXPECT_EQ(FirstColumn(b * BLOCK_ROWS + 5), -2.0) << b;
}

// Nine year files and at most eight writers: some writer's gathered batch holds records of two of them. Each file's blocks thaw under its own record.
TEST_F(XStoreFrozenWriteTest, AGatheredBatchWithSeveralYearFilesThawsEachOfThem) {
    static_assert(XStoreTunables::WAL_SHARD_COUNT < 9);
    constexpr uint64_t YEAR_ROWS = 365 * 86400;   // y = 0 is the fixture's 2020, then 2021..2028
    for (uint64_t y = 1; y <= 8; ++y) ASSERT_NE(SyncInsert(y * YEAR_ROWS, 1.0).find("[INFO]"), std::string::npos);
    while (xstore::PendingMaps::AnyPending()) std::this_thread::sleep_for(std::chrono::milliseconds(5));   // a pending fold would refuse the freeze
    FreezeFrozenDb();
    const uint64_t frozen_before = xstore::frozen::TotalFrozenBlocks().load();
    const auto insert_async = [&](uint64_t row) {
        XStore_Proto::UnaryInsert_REP rep;
        store->UnaryInsert(T0 + row, MakeRow({FDouble(2.0), FUInt64(1), FBytes(std::string(8, 'y'))}), "FROZENDB", &rep, XStore_Proto::ASYNC);
    };
    walring::PauseWriterForTests(1);   // every writer parks at its next batch
    for (uint64_t y = 0; y <= 8; ++y) insert_async(y * YEAR_ROWS + 1);
    std::this_thread::sleep_for(std::chrono::milliseconds(200));   // every writer that got a row is parked holding it
    for (uint64_t y = 0; y <= 8; ++y) insert_async(y * YEAR_ROWS + 2);
    walring::PauseWriterForTests(0);
    for (uint64_t y = 0; y <= 8; ++y) ASSERT_NE(SyncInsert(y * YEAR_ROWS + 3, 3.0).find("[INFO]"), std::string::npos);
    EXPECT_EQ(xstore::frozen::TotalFrozenBlocks().load(), frozen_before - 9);
    for (uint64_t y = 0; y <= 8; ++y) {
        if (y != 0) EXPECT_EQ(FirstColumn(y * YEAR_ROWS), 1.0) << y;
        EXPECT_EQ(FirstColumn(y * YEAR_ROWS + 1), 2.0) << y;
        EXPECT_EQ(FirstColumn(y * YEAR_ROWS + 2), 2.0) << y;
        EXPECT_EQ(FirstColumn(y * YEAR_ROWS + 3), 3.0) << y;
    }
}

}  // namespace
