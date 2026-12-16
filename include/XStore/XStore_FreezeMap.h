#pragma once
// Which freeze blocks of a year file are frozen (docs/superpowers/specs/2026-11-22-cold-block-compression-design.md, "Architecture" 1).
// The truth is in the blocks themselves (the 0xFB image at the start of a frozen block's range); this map is the in-memory index of that truth,
// persisted as <year>.frz so start-up does not have to read every block. Under <db dir>/frozen.marker a missing or corrupt .frz is rebuilt from
// the blocks (RebuildFromBlocks): a thaw removes it. Without the marker a missing .frz means "nothing frozen".
#include <algorithm>
#include <atomic>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "include/XStore/XStore_Tunables.h"
#include "include/XStore/XStore_ZoneMap.h"

namespace xstore::frozen {

// A zone-map block (RowsPerBlock rows) is cut into PARTS freeze blocks of ceil(rows / PARTS) rows, the last one shorter. Block numbers count freeze
// blocks of the year: block = zone_block * PARTS + part. Nothing here depends on the file's contents, so every reader derives the same boundaries.
struct Geometry {
    static constexpr uint64_t PARTS = XStoreTunables::FREEZE_PARTS_PER_ZONE_BLOCK;

    uint16_t row_length = 0;
    uint64_t rows_per_zone_block = 1;
    uint64_t rows_per_part = 1;

    [[nodiscard]] static Geometry For(uint16_t row_length) {
        Geometry g;
        g.row_length = row_length;
        g.rows_per_zone_block = RowsPerBlock(row_length);
        g.rows_per_part = std::max<uint64_t>(1, (g.rows_per_zone_block + PARTS - 1) / PARTS);
        return g;
    }
    [[nodiscard]] uint64_t BlockOfRow(uint64_t row) const { return (row / rows_per_zone_block) * PARTS + (row % rows_per_zone_block) / rows_per_part; }
    [[nodiscard]] uint64_t FirstRow(uint64_t block) const { return (block / PARTS) * rows_per_zone_block + (block % PARTS) * rows_per_part; }
    // 0 for a part that starts past the end of its zone-map block: the rounded-up part size can cover the zone block in fewer than PARTS parts
    // (34 rows per zone block -> parts of 5 rows -> part 7 is empty).
    [[nodiscard]] uint64_t RowCount(uint64_t block) const {
        const uint64_t start = (block % PARTS) * rows_per_part;
        return start >= rows_per_zone_block ? 0 : std::min(rows_per_part, rows_per_zone_block - start);
    }
    [[nodiscard]] uint64_t ByteOffset(uint64_t block) const { return FirstRow(block) * row_length; }
    [[nodiscard]] uint64_t ByteLength(uint64_t block) const { return RowCount(block) * row_length; }
    [[nodiscard]] uint64_t BlockCountForRows(uint64_t total_rows) const { return total_rows == 0 ? 0 : BlockOfRow(total_rows - 1) + 1; }
    // Real, wholly inside the file and big enough that the filesystem's page rounding does not eat the saving.
    [[nodiscard]] bool Freezable(uint64_t block, uint64_t total_rows) const {
        return RowCount(block) != 0 && FirstRow(block) + RowCount(block) <= total_rows && ByteLength(block) >= XStoreTunables::FREEZE_MIN_BLOCK_BYTES;
    }
};

// Frozen blocks anywhere in the process: the gate every reader and writer tests first (one relaxed load; a database with nothing frozen pays only that).
// It never undercounts: it is raised before a block is published as frozen and lowered only after it is published as raw, so it never reads 0 while
// some map shows a frozen block. Ordering against the block's bytes comes from the caller's range lock, not from this counter.
inline std::atomic<uint64_t> &TotalFrozenBlocks() {
    static std::atomic<uint64_t> total{0};
    return total;
}

// The rows a year file holds (size / row_length, the year's +1 row included). Every map is created with this value, so two callers never disagree.
[[nodiscard]] inline uint64_t FileRowCount(const std::string &data_path, uint16_t row_length) {
    std::error_code ec;
    const auto size = std::filesystem::file_size(data_path, ec);
    return ec || row_length == 0 ? 0 : static_cast<uint64_t>(size) / row_length;
}

// First come, first served. A Freeze call retakes the file's lock block after block; with std::mutex a write waiting to thaw a block lost that race
// for as long as the call ran (measured 2026-12-08: 23 s, 1,559 freezes ahead of it).
class TicketMutex {
public:
    void lock() {
        const uint32_t ticket = next_.fetch_add(1, std::memory_order_relaxed);
        for (uint32_t now; (now = serving_.load(std::memory_order_acquire)) != ticket;) serving_.wait(now, std::memory_order_acquire);
    }
    [[nodiscard]] bool try_lock() {   // only when nobody holds it or waits for it
        uint32_t ticket = serving_.load(std::memory_order_acquire);
        return next_.compare_exchange_strong(ticket, ticket + 1, std::memory_order_acquire, std::memory_order_relaxed);
    }
    void unlock() {
        serving_.fetch_add(1, std::memory_order_release);
        serving_.notify_all();
    }
    [[nodiscard]] uint32_t HoldersAndWaitersForTests() const { return next_.load() - serving_.load(); }

private:
    std::atomic<uint32_t> next_{0};
    std::atomic<uint32_t> serving_{0};
};

class FreezeMap {
public:
    // total_rows: the rows the file holds, from FileRowCount. A row_length of 0 makes a map with no blocks (nothing can be frozen).
    FreezeMap(std::string data_path, uint16_t row_length, uint64_t total_rows);
    ~FreezeMap();
    FreezeMap(const FreezeMap &) = delete;
    FreezeMap &operator=(const FreezeMap &) = delete;

    [[nodiscard]] const Geometry &geometry() const { return geometry_; }
    [[nodiscard]] uint64_t total_rows() const { return total_rows_; }
    [[nodiscard]] uint64_t block_count() const { return block_count_; }
    [[nodiscard]] const std::string &data_path() const { return data_path_; }
    // The registry replaced, dropped or (for a removal) retired this map, always while holding op_mutex() (Drop* after removing it from the registry; GetOrCreate retires it
    // before it replaces the slot, under the registry lock). An operation that got the map before the swap MUST check this after taking op_mutex() and
    // refuse: a block frozen into a retired map is invisible to every reader.
    [[nodiscard]] bool retired() const { return retired_.load(std::memory_order_acquire); }
    // Fail-stop (plan amendment D1): an operation could neither finish nor undo itself after its journal record was durable. Sticky for the process:
    // the journal is left for the next start, freeze and thaw of the file are refused, writers of the file must be refused, and reads of the affected
    // block may report its rows absent. It counts as one block in TotalFrozenBlocks() so the gate stays open for the writers' check.
    [[nodiscard]] bool failed() const { return failed_.load(std::memory_order_acquire); }
    // Under op_mutex(). True the first time (the caller logs it).
    bool MarkFailed();
    // Sticky for the process: a removal left this map registered (FreezeRegistry::DropPrefix with keep_frozen), so no later removal forgets it.
    [[nodiscard]] bool kept() const { return kept_.load(std::memory_order_acquire); }

    [[nodiscard]] bool IsFrozen(uint64_t block) const { return block < block_count_ && frozen_length_[block].load(std::memory_order_acquire) != 0; }
    [[nodiscard]] uint32_t FrozenLength(uint64_t block) const { return block < block_count_ ? frozen_length_[block].load(std::memory_order_acquire) : 0; }
    // The block's last written sequence number. Only meaningful under op_mutex().
    [[nodiscard]] uint64_t Sequence(uint64_t block) const { return block < block_count_ ? sequence_[block] : 0; }

    // Whether some frozen block overlaps rows [first_row, row_end) / bytes [begin, end).
    [[nodiscard]] bool AnyFrozenInRows(uint64_t first_row, uint64_t row_end) const;
    [[nodiscard]] bool AnyFrozenInBytes(uint64_t begin, uint64_t end) const;
    // The first frozen block in [block, limit); block_count() when there is none (a reader passes the block after its range: the search stops there).
    [[nodiscard]] uint64_t NextFrozenAtOrAfter(uint64_t block, uint64_t limit = ~uint64_t{0}) const;
    [[nodiscard]] uint64_t FrozenCount() const { return frozen_count_.load(std::memory_order_relaxed); }

    // The one operation at a time per file: freeze, thaw and recovery hold it. SetFrozen/SetRaw/Save/Load/RebuildFromBlocks are called under it.
    [[nodiscard]] TicketMutex &op_mutex() { return op_mutex_; }
    // The thaws whose journal records are still live (the data sync, the .frz removal and the journal clear are left to SettlePendingThaws): the end of
    // those records in the journal (0: none), under op_mutex(); and how many blocks they hold, readable without it. A file with pending thaws is not
    // replaced by another layout (FreezeRegistry::GetOrCreate) and is settled by the checkpointer before it syncs the file.
    [[nodiscard]] uint64_t journal_end() const { return journal_end_; }
    [[nodiscard]] uint32_t PendingThaws() const { return pending_thaws_.load(std::memory_order_acquire); }
    void AddPendingThaws(uint64_t end, uint32_t blocks) {
        journal_end_ = end;
        pending_thaws_.fetch_add(blocks, std::memory_order_acq_rel);
    }
    void ClearPendingThaws() {
        journal_end_ = 0;
        pending_thaws_.store(0, std::memory_order_release);
    }
    void SetFrozen(uint64_t block, uint32_t image_length, uint64_t sequence);
    void SetRaw(uint64_t block, uint64_t sequence);

    // <year>.frz next to the data file: written to a temporary file and renamed (and the directory synced), so it is whole or absent. With nothing
    // frozen it is RemoveFrz(); otherwise EnsureMarker() comes first. On failure *dir_sync_failed (when given) tells whether a directory fsync failed:
    // that one must not be retried (the sticky rule of XStore_WalCheckpoint.h), so the caller cannot fall back to RemoveFrz().
    [[nodiscard]] bool Save(bool *dir_sync_failed = nullptr) const;
    static constexpr uint64_t NO_BLOCK = ~uint64_t{0};
    // Creates <db dir>/frozen.marker and syncs its directory; once that succeeded it is a no-op for this map, until then every call retries both.
    // Called under op_mutex(), before anything frozen reaches the disk (journal record or .frz).
    [[nodiscard]] bool EnsureMarker() const;
    // Unlinks <year>.frz and syncs its directory (also when it did not exist). Called under op_mutex(). *dir_sync_failed as for Save().
    [[nodiscard]] bool RemoveFrz(bool *dir_sync_failed = nullptr) const;
    // Under op_mutex(). The .frz is durably gone: set by a RemoveFrz() that succeeded, cleared by every Save().
    [[nodiscard]] bool frz_removed() const { return frz_removed_; }
    // Saves the .frz if this map removed it, holds frozen blocks and is neither failed, retired nor kept. A failed save warns (the next start
    // rebuilds). False only for a failed directory sync, which is never retried: the caller must fail the map. op_mutex held.
    [[nodiscard]] bool SaveIfRemoved();
    // Under op_mutex(). Whether this map already synced the journal's directory entry (the .fjr is truncated between operations and unlinked only
    // with its year).
    [[nodiscard]] bool journal_synced() const { return journal_synced_; }
    void set_journal_synced(bool synced) const { journal_synced_ = synced; }
    // false only for a .frz that exists and cannot be trusted (bad magic, size or CRC, other geometry or file size, an entry that is out of order or
    // outside a freezable block): the map is left as it was then. A missing file is true (nothing frozen). Start-up only.
    [[nodiscard]] bool Load();
    // Rebuilds the state from the data file: the header at the start of every freezable block's range. Skips the holes. On a read error the map is left
    // as it was and false is returned. A block that starts with the magic but whose header is implausible (version, codec, flags, lengths, row count)
    // is logged and registered FROZEN with image length ByteLength(block), so its bytes are never taken for rows: the decoder reports it corrupt (rows
    // read absent, a thaw fails, writes are refused), except when only the row count is wrong, which the decoder does not check: the image then
    // decodes normally. Start-up only.
    [[nodiscard]] bool RebuildFromBlocks(int fd);

    [[nodiscard]] static std::string FrzPath(const std::string &data_path);
    [[nodiscard]] static std::string MarkerPath(const std::string &data_path);   // <db dir>/frozen.marker: some year of this database may have frozen blocks
    [[nodiscard]] static bool FrzExists(const std::string &data_path);

private:
    friend class FreezeRegistry;
    struct Entry {
        uint64_t block;
        uint64_t sequence;
        uint32_t image_length;
    };
    // Makes `entries` (ascending blocks) the whole frozen state, block by block, so the gate never dips while blocks stay frozen.
    void Replace(const std::vector<Entry> &entries);

    std::string data_path_;
    Geometry geometry_;
    uint64_t total_rows_;
    uint64_t block_count_;
    std::unique_ptr<std::atomic<uint32_t>[]> frozen_length_;   // 0 = raw, else the image's length (header + payload)
    std::vector<uint64_t> sequence_;
    std::atomic<uint64_t> frozen_count_{0};
    std::atomic<bool> retired_{false};
    std::atomic<bool> failed_{false};
    std::atomic<bool> kept_{false};   // written under the registry lock
    mutable std::atomic<bool> marker_durable_{false};
    mutable bool journal_synced_{false};   // under op_mutex_
    mutable bool frz_removed_{false};      // under op_mutex_
    uint64_t journal_end_ = 0;             // under op_mutex_
    std::atomic<uint32_t> pending_thaws_{0};
    TicketMutex op_mutex_;
};

// One map per data file that has ever had a block frozen in this process (or whose .frz was loaded at start-up).
class FreezeRegistry {
public:
    [[nodiscard]] static FreezeRegistry &Instance();
    [[nodiscard]] static bool Any() { return TotalFrozenBlocks().load(std::memory_order_relaxed) != 0; }
    // Whether any map was ever kept: the inserts' gate to YearBlocked().
    [[nodiscard]] static bool AnyKept() { return any_kept_.load(std::memory_order_relaxed); }

    [[nodiscard]] std::shared_ptr<FreezeMap> Find(const std::string &data_path) const;
    // A map with frozen blocks, or one whose op_mutex() is held, is never replaced (the caller gets it back); otherwise a map of another layout is
    // retired and replaced. Lock order: the registry lock may try (never wait for) op_mutex(); never call into the registry while holding op_mutex().
    [[nodiscard]] std::shared_ptr<FreezeMap> GetOrCreate(const std::string &data_path, uint16_t row_length, uint64_t total_rows);
    // Remove maps from the registry, then wait for each one's op_mutex() (an in-flight freeze or thaw finishes first) and mark it retired, so no
    // operation of those maps touches the files once these return (a fresh map from a later GetOrCreate can, so a caller that needs "no operation
    // at all" drops only after the file is unlinked and cannot be re-created). The registry lock is not held while waiting. Callers must not hold an op_mutex() or a range
    // lock on any affected file (deadlock). A GetOrCreate of the same path after the removal gets a fresh map, never the one being retired.
    void Drop(const std::string &data_path);
    // Every map under a database directory (or the one map of a year file's path). keep_frozen: maps with frozen blocks or failed stay registered
    // (a removal whose files a request still reads: its later reads must still know which bytes are images). Such a map is marked kept(), and neither
    // Drop nor DropPrefix removes it afterwards: a later removal cannot see the requests the earlier one gave up on. Returns the maps left under the
    // prefix.
    size_t DropPrefix(const std::string &path_prefix, bool keep_frozen = false);
    // The keeping half of DropPrefix(prefix, true), removing and allocating nothing: for a removal that is unwinding (it may already have dropped
    // handles from the caches that requests still hold, so no retry could tell).
    void KeepPrefix(const std::string &path_prefix) noexcept;
    // Retires the maps under the prefix as Drop does (waiting for the operation in progress on each) but leaves them registered: readers keep finding
    // them, and no further operation starts. A removal calls it before it deletes files an operation would write.
    void RetirePrefix(const std::string &path_prefix);
    // A clean shutdown: writes back the .frz of every map whose thaws removed it, so the next start loads it instead of reading every block. Failed,
    // retired and kept maps are skipped; a failure is logged (the next start rebuilds the map).
    void SaveRemovedFrz();
    // Appends the data path of every map that has pending thaws and is neither retired nor failed (a failed one keeps its journal for the next start).
    void PendingThawPaths(std::vector<std::string> &out) const;
    void Clear();                                      // tests: kept maps too

private:
    static void Retire(const std::vector<std::shared_ptr<FreezeMap>> &maps);
    static void KeepIfImages(FreezeMap &map) noexcept;   // under the registry lock: a map with frozen blocks, or failed, becomes kept

    static inline std::atomic<bool> any_kept_{false};
    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, std::shared_ptr<FreezeMap>> maps_;
};

// The map of a file, or null: when nothing in the process is frozen this is one relaxed load and no lookup. Look it up per operation under the
// caller's range lock and never keep it across a lock release: a freeze that completes after an unlocked null lookup is otherwise missed.
[[nodiscard]] inline std::shared_ptr<FreezeMap> MapFor(const std::string &data_path) {
    return FreezeRegistry::Any() ? FreezeRegistry::Instance().Find(data_path) : nullptr;
}

// A removal kept this file's map and the data file is gone: no file is created under it (XStore::OpenDataFile) and no insert is admitted until a
// restart. Callers check FreezeRegistry::AnyKept() first (one relaxed load, before the path is even built).
[[nodiscard]] bool YearBlocked(const std::string &data_path);

}  // namespace xstore::frozen
