#pragma once
// Freezing, thawing and recovery of a year file's blocks, and the frozen-aware reads and write guards built on them
// (docs/superpowers/specs/2026-11-22-cold-block-compression-design.md, "Freeze protocol" and "Read paths").
//
// Failure rule (plan amendment D1): a live journal record never coexists with writers being allowed into its block. An operation that fails after
// its record is durable undoes itself (raw rows or image written back, data synced, journal cleared) when the failure was not a sync error; a failed
// sync, or a failed undo, is FAIL-STOP: the file's map is marked failed (FreezeMap::failed(): writers and further operations of the file are refused,
// the journal is kept for the next start) and the WAL checkpointer is poisoned before the block's lock is released, so no ring record whose apply
// fails afterwards is trimmed. No abort. A crash (a test hook throwing) runs none of this: the record is redone at the next start.
#include <sys/types.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "include/XStore/XStore_FreezeMap.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_FrozenColumns.h"
#include "include/XStore/XStore_RowScan.h"
#include "include/XStore/XStore_Tunables.h"

namespace xstore::frozen {

// ---- operations (Task 3) ----

// The steps of freeze and thaw after which a test can "crash" the process by throwing from the hook. Production never sets one.
// kMapSaved: the .frz has been durably removed (a freeze and a thaw alike).
enum class Step { kJournalWritten, kDataWritten, kHolePunched, kDataSynced, kMapSaved,
                  kPoisonStored,       // in a fail-stop: the checkpointer poisoned, the file not yet marked failed
                  kRemovalUnlinked,    // in RemoveDB / RemoveDBFiles: data files unlinked and dropped from the caches, freeze maps not yet dealt with
                  kPrepared };         // in a freeze: every block of the batch compressed, nothing locked, nothing on disk
void SetStepHookForTests(std::function<void(Step)> hook);
void Reached(Step step);   // runs the hook
// I/O calls a test can make fail (the hook returns true: the call is not made and fails with EIO). kJournalSync covers the journal's fdatasync and
// its directory fsync (the latter only until one succeeded for the map), kJournalWrite the record's payload pwrite (after its header), kDataWrite the image pwrite of a freeze and the raw-row write of a
// thaw, kPunch the freeze's hole punch (after the image is written), kPartialWrite a freeze's image write or a thaw's row write that stops after
// its first half,
// kRestoreWrite the write of an undo, kSave the .frz save (not as a directory sync failure), kJournalRead the read of a journal (start-up, and the
// look at an existing one before a new record is written), kJournalRemove / kFrzRemove the unlink of a removed year's .fjr / .frz
// (RemoveYearFreezeFiles). kCommitRemove is a freeze's or thaw's removal of the .frz (reached only when it is not already known to be gone).
enum class FaultPoint { kJournalSync, kJournalWrite, kDataWrite, kPunch, kPartialWrite, kDataSync, kRestoreWrite, kSave, kJournalClear, kJournalRead,
                        kJournalRemove, kFrzRemove, kCommitRemove, kSaveDirSync };
void SetFaultHookForTests(std::function<bool(FaultPoint)> hook);

// The minimum saving a frozen image must reach, in percent of its block, and the same as a ratio: 100 / (100 - percent).
void SetMinSavingPercent(unsigned percent);
// XSTORE_FREEZE_MIN_SAVING: digits only, 5..90. False for anything else (the server then refuses to start).
[[nodiscard]] bool ParseMinSavingPercent(const char *text, unsigned &percent);
[[nodiscard]] double DefaultMinRatio();

// The method and column choices of one database, kept between Freeze calls (spec 2026-11-29, "Choosing a method"; spec 2026-12-07).
struct MethodChooser {
    uint32_t encoded = 0;                     // blocks encoded so far: every FREEZE_SAMPLE_EVERY-th of them is a sample
    Method current = Method::kZstdRows;       // the smallest method of the last sample
    Method frozen_with = Method::kZstdRows;   // the method of the last block frozen
    ColumnHints hints;                        // the column method's remembered encodings
};

struct Options {
    double min_ratio = DefaultMinRatio();
    const ColumnLayout *columns = nullptr;   // null: the column method cannot encode
    MethodChooser *chooser = nullptr;        // null: every block is a sample
    uint8_t methods = ALL_METHODS;           // the methods offered (MethodBit)
};

// The methods the operator command offers: all of them, unless a test narrows them.
void SetOfferedMethodsForTests(uint8_t methods);
[[nodiscard]] uint8_t OfferedMethods();

// The image to freeze a block with. A sample block tries every offered method and keeps the smallest; another uses the chooser's current one.
// False: no offered method could encode the block.
[[nodiscard]] bool ChooseImage(const std::string &raw, uint32_t row_count, uint64_t sequence, const Options &options, std::string &image, Method &method);

// kRetired: the map was retired by the registry (the year is being removed or replaced): nothing was done, the caller abandons the year (F3).
// kError also covers a failed file (FreezeMap::failed()) and a failure that was undone or fail-stopped.
enum class FreezeResult { kFrozen, kAlreadyFrozen, kNotFreezable, kNotCompressible, kError, kRetired };

// One block of a batch: `block` in, `result` and (when kFrozen) `method` out.
struct FreezeItem {
    uint64_t block = 0;
    FreezeResult result = FreezeResult::kError;
    Method method = Method::kZstdRows;
};

// Freezes blocks of one year file under one journal record: at most FREEZE_BATCH_BLOCKS, ascending (more: std::invalid_argument). Each block is read
// under its own READ lock and compressed with no lock held. Then one WRITE range lock from the first block to the last and the file's op mutex cover
// a re-check of every block (compressed again if its rows or sequence changed) and the commit.
void FreezeBlocks(int fd, FreezeMap &map, std::span<FreezeItem> items, const Options &options = {});
// One block: FreezeBlocks of one item.
[[nodiscard]] FreezeResult FreezeBlock(int fd, FreezeMap &map, uint64_t block, const Options &options = {});

// A freeze or thaw removes the .frz rather than rewriting it per block; this writes it back after a run of them (takes the map's op_mutex). A
// failed save only warns: the next start rebuilds the map from the blocks.
void SaveAfterRun(FreezeMap &map);
// Blocks encoded with the choices FreezeDatabase remembers for this database (upper-case name); 0 when it remembers none.
[[nodiscard]] uint32_t BlocksRememberedForTests(const std::string &db_name);
// Tests: drops what every database remembers (the method chosen last), as a restart does. The memory is per process and keyed by name, so a test that
// narrows the offered methods would otherwise inherit the previous test's choice and skip every block until the next sampling block.
void ForgetFreezeChoicesForTests();
// Writes the block's raw rows back (zero pages stay holes) and settles it (see ThawBlocks). True also when the block was already raw. False: not thawed (a damaged image, an I/O
// error, a failed file, or a retired map: callers that must tell the last one apart test map.retired() after a false return).
// FreezeBlocks and ThawBlock throw std::bad_alloc only while no whole journal record exists (nothing was changed). Out of memory after that is
// D1 fail-stop: the file failed and the checkpointer poisoned under the block's lock, then kError / false.
[[nodiscard]] bool ThawBlock(int fd, FreezeMap &map, uint64_t block);
// Settles the thaws whose journal records are still live (ThawBlocks leaves them to it): syncs the data file, durably removes the .frz and clears the
// journal. kNothing: the file has none (or no map, or the map is retired or failed). kFailed: fail-stopped (the checkpointer is poisoned, the journal kept).
// Called by the checkpointer before it syncs a file (walring::SettleThawsOf), by a freeze before its record, and by ThawBlock. Takes the map's op_mutex.
enum class SettleResult { kNothing, kSettled, kFailed };
[[nodiscard]] SettleResult SettlePendingThaws(const std::string &data_path);
// ThawBlock for several blocks of one year file under one journal record: ascending, no block twice, at most FREEZE_BATCH_BLOCKS (more:
// std::invalid_argument). True only when every listed block is raw on return; a damaged or unreadable one stays frozen and the others are thawed.
// The journal record is the only flush: the rows are written and published raw, but the record stays live (FreezeMap::PendingThaws) until
// SettlePendingThaws, so a caller that needs the thaw complete on disk calls that (ThawBlock does).
[[nodiscard]] bool ThawBlocks(int fd, FreezeMap &map, std::span<const uint64_t> blocks);

// pwrite of a block's raw rows that leaves whole pages of zeros as holes (the owner's rule: year files stay sparse).
[[nodiscard]] bool WriteSparse(int fd, uint64_t offset, const char *bytes, size_t length);

// kDamaged: the block's content is bad (image length out of bounds, image cut short by the end of the file, no image, header/CRC/zstd): counted in
// DamagedBlockReads() and logged at most once a minute; readers read its rows as absent. kFailed: an I/O error (errno kept) or no memory (ENOMEM):
// nothing is known about the rows, so readers fail; reading them as absent would build indexes that miss rows for good. Thaw and recovery fail on
// both (the image is the only copy of the rows).
enum class BlockRead { kOk, kDamaged, kFailed };
// The raw rows of a frozen block (header and CRC verified); `raw` is unspecified unless kOk.
// row_limit (0 = all): a columns block decodes only its first row_limit rows; the rest of `raw` is stale.
[[nodiscard]] BlockRead ReadBlock(int fd, const FreezeMap &map, uint64_t block, std::string &raw, uint32_t row_limit = 0);
[[nodiscard]] bool ReadBlockRaw(int fd, const FreezeMap &map, uint64_t block, std::string &raw);   // ReadBlock(...) == kOk
// Tests: while set, every ReadBlock fails as if its allocation threw std::bad_alloc (kFailed, ENOMEM).
void SetReadAllocationThrowsForTests(bool throws);
// Damaged-block reads since the process started (every reader, before the log's rate limit).
[[nodiscard]] uint64_t DamagedBlockReads();

// The first block at or after `block` whose byte range overlaps a data extent of the file; map.block_count() when there is none. A failing
// SEEK_DATA other than ENXIO (unsupported filesystem) does not skip anything: it returns `block`.
[[nodiscard]] uint64_t NextBlockWithData(int fd, const FreezeMap &map, uint64_t block);

struct RecoveryResult {
    bool recovered = false;   // a journal record was redone
    bool ok = true;           // false: the record could not be read or redone; the file is failed (fail-stop) and the journal kept for the next start
    bool retired = false;     // the map was retired before recovery could run: nothing was done
};
// Start-up, before anything reads or writes the file: redoes the file's journal record, if a whole one is there, and clears it. A torn record (bad
// size or checksum) is discarded: the data file was not touched before the record was durable. A journal that cannot be read is NOT discarded.
// Running out of memory is a failure like any other (fail-stop, ok = false): it does not throw std::bad_alloc.
[[nodiscard]] RecoveryResult RecoverFile(int fd, FreezeMap &map);

// ---- readers (Task 4) ----
//
// Every reader holds a READ range lock on the rows it reads (every read path already does), and looks the map up under it. A freeze or thaw takes the
// WRITE lock of the WHOLE block, so the state and bytes of any block that overlaps a reader's lock cannot change under it, even where the reader
// decodes a block whose image lies outside its lock (a lock that starts or ends inside the block): there are no lock-free reads of block bytes.
//
// A failed file (FreezeMap::failed(), plan amendment D1) may hold an image in a block the map lists raw (a freeze that fail-stopped after writing it):
// in a failed file a raw-listed block that starts with the magic reads as absent (zeros, or not visited), never as rows. A raw slot never starts with it.

// pread over the raw layout: the bytes [offset, offset + len) as the rows would be if nothing were frozen. Returns len, or fewer only when the file
// ends first (unlike ::pread, never short otherwise: raw runs are read to the end), or -1 with errno set: the I/O error of a read, or ENOMEM when a
// frozen block could not be decoded for lack of memory. A damaged frozen block's bytes, and a failed file's stray image, read as zeros (absent) and
// count as read. With nothing frozen in the range (and the file not failed) it is exactly one ::pread, short reads included.
[[nodiscard]] ssize_t PreadRaw(int fd, const FreezeMap &map, void *buf, size_t len, off_t offset);
// The map is looked up here, per call: callers pass the PATH, never a map they looked up earlier (one looked up before the caller's lock could miss a
// freeze that starts in between). A plain ::pread when nothing is frozen in the process (one relaxed load).
[[nodiscard]] inline ssize_t Pread(const std::string &data_path, int fd, void *buf, size_t len, off_t offset) {
    if (const std::shared_ptr<FreezeMap> map = MapFor(data_path)) return PreadRaw(fd, *map, buf, len, offset);
    return ::pread(fd, buf, len, offset);
}

// The raw rows [first_row, first_row + rows) of a year read from its mapping (`mapped_base` is the start of the year file, mapped whole): the frozen
// blocks decoded, the rest copied, into `out` (grown as needed, never shrunk). Returns out.data(). A damaged block's rows come back as zeros (absent),
// logged at most once a minute.
[[nodiscard]] const char *MaterializeRows(const FreezeMap &map, const char *mapped_base, uint64_t first_row, uint64_t rows, std::vector<char> &out);

// MaterializeRows into a caller's buffer: the rows land at `dst` (room for rows * row_length bytes), nothing else is written. Returns dst. The scan
// handle (XStore_ScanLock.h) decodes one requested range at its own offset of the scan's buffer with it. With `want`, a columns block decodes only
// those bytes of each row, and the row header (see DecodeBlock): the rest of each row is undefined. poison_scratch (tests): a block cut by the range's
// ends is decoded into a buffer filled with 0xA5 first, so that what was not decoded is garbage there too.
const char *MaterializeRowsInto(const FreezeMap &map, const char *mapped_base, uint64_t first_row, uint64_t rows, char *dst,
                                const CellBytes *want = nullptr, bool poison_scratch = false);

// Frozen blocks decoded with a `want` since the process started. Tests only.
[[nodiscard]] uint64_t PartialBlockDecodesForTests();

// Frozen blocks a MaterializeRows / MaterializeRowsInto call has tried to decode since the process started (a damaged one counts). Tests only.
[[nodiscard]] uint64_t MaterializedBlocksForTests();

// A failed file only: whether `block`, listed raw, starts with the magic (see above). Reads its first byte.
[[nodiscard]] bool RawListedBlockHoldsImage(int fd, const FreezeMap &map, uint64_t block);

// The map's rows are `row_length` bytes; otherwise logs and returns false (F6: a year's row length never changes while it has frozen blocks; a reader
// refuses rather than index a decoded block with the wrong stride).
[[nodiscard]] bool LayoutMatches(const FreezeMap &map, uint16_t row_length);

// ForEachDataRow (XStore_RowScan.h) that also visits the live rows of frozen blocks (decoded). Rows of all-zero slots are not visited in a frozen
// block; callers keep their own row[0]==0 check, as for ForEachDataRow. A damaged block's rows are not visited (absent; the result stays true,
// except in a failed file, where it makes the result false); a block that cannot be read or decoded (BlockRead::kFailed), a failed file's stray image
// and another row length make the result false. With nothing frozen in the range it is plain ForEachDataRow. The map is looked up once, here: the
// caller's chunk is under its READ lock (rebuild and fold callers lock per chunk; the start-up rebuild runs before any request).
template <class Fn>
[[nodiscard]] bool ForEachDataRowFrozen(const std::string &data_path, int fd, uint64_t total_rows, uint16_t row_length, Fn &&fn, uint64_t first_row = 0,
                                        std::vector<char> *scratch = nullptr) {
    if (total_rows <= first_row) return true;
    const std::shared_ptr<FreezeMap> frozen_owner = MapFor(data_path);
    const FreezeMap *frozen = frozen_owner.get();
    if (frozen == nullptr || (!frozen->failed() && frozen->FrozenCount() == 0)) return ForEachDataRow(fd, total_rows, row_length, fn, first_row, scratch);
    // The layout before the range test: first_row and total_rows count rows of the caller's length, AnyFrozenInRows counts the map's.
    if (!LayoutMatches(*frozen, row_length)) return false;
    if (!frozen->failed() && !frozen->AnyFrozenInRows(first_row, total_rows)) return ForEachDataRow(fd, total_rows, row_length, fn, first_row, scratch);
    const Geometry &g = frozen->geometry();
    const bool failed = frozen->failed();
    const uint64_t limit = g.BlockOfRow(total_rows - 1) + 1;   // total_rows > first_row here; M4: no search past the range
    bool complete = true;
    uint64_t cursor = first_row;
    std::string raw;   // local, not thread_local: fn may read another frozen file on this thread
    std::vector<char> local_scratch;
    if (scratch == nullptr) scratch = &local_scratch;   // one read buffer for every raw span of this call
    while (cursor < total_rows) {
        const uint64_t block = g.BlockOfRow(cursor);
        const uint64_t block_end = g.FirstRow(block) + g.RowCount(block);
        if (frozen->IsFrozen(block)) {
            const uint64_t first = g.FirstRow(block);
            const BlockRead read = ReadBlock(fd, *frozen, block, raw);
            // In a failed file a damaged-reading block may be a redo that did not finish: its rows are recoverable, so an index must not be marked clean.
            if (read == BlockRead::kFailed || (failed && read == BlockRead::kDamaged)) complete = false;
            if (read == BlockRead::kOk) {
                for (uint64_t r = cursor; r < std::min(block_end, total_rows); ++r) {
                    const char *row = raw.data() + (r - first) * row_length;
                    if (row[0] != 0) fn(r, row);
                }
            }
            cursor = block_end;
        } else if (failed && block < frozen->block_count() && RawListedBlockHoldsImage(fd, *frozen, block)) {
            complete = false;   // the rows read as absent
            cursor = block_end;
        } else {
            // A failed file goes block by block, each stopping at its own end (M1: the next block's first row can be past it when the zone-map block
            // has an empty part); otherwise a run of raw blocks up to the next frozen one.
            uint64_t span_end = total_rows;
            if (failed) {
                if (block < frozen->block_count()) span_end = std::min(total_rows, block_end);
            } else if (const uint64_t next = frozen->NextFrozenAtOrAfter(block, limit); next < frozen->block_count()) {
                span_end = std::min(total_rows, g.FirstRow(next));
            }
            if (!ForEachDataRow(fd, span_end, row_length, fn, cursor, scratch)) complete = false;
            cursor = span_end;
        }
    }
    return complete;
}

// ---- writers (Task 6) ----
//
// Every write to a year file's row bytes (the WAL apply on every path, the three deletes) takes its WRITE range lock through LockThawedRows or
// LockThawedBytes. They take the lock (take()), and with nothing frozen or failed in the process return at once: one relaxed load, no lookup, no
// allocation. Otherwise, under that lock, they look the file's map up and return holding the lock when none of the blocks the write touches is frozen.
// A frozen one is thawed with the lock dropped (drop()): ThawBlocks takes the WRITE locks of the whole blocks, and a thread must not hold a range of a
// file while it waits for an overlapping one. Then the lock is retaken and the blocks checked again: a freeze needs the block's WRITE lock, which
// overlaps the writer's, so the state cannot change while the writer holds its lock, but a freeze can complete between the thaw and the retake.
//
// Return true: the lock is held and every touched block is raw. False: the lock is NOT held, and the caller takes its "DB removed" exit: either a
// block needs a thaw but `fd`'s file is unlinked (the year was removed; the map may already be a re-created file's, which this descriptor must
// never thaw), or a thaw found the map retired and removed() says the writer's database is gone. A retired map with removed() false (one year removed, or an unfrozen map
// replaced) is looked up again in another round. That relies on F3 / F4: a map is dropped only after its file was unlinked and replaced only
// with no frozen block, so a writer that then finds no map writes into no image. (RemoveDB retires its maps before the unlink, with removed() already
// true; RemoveDBFiles retires after it.) Throws std::runtime_error, the lock NOT held, when the file is
// failed (D1), its map has another row length (F6), a thaw fails (D5: at once, nothing written), or LOCK_THAWED_MAX_ROUNDS rounds did not end
// in a lock over raw blocks; std::bad_alloc propagates too (from a thaw only while nothing was journaled). Callers catch std::exception and
// fail the write.
inline constexpr int LOCK_THAWED_MAX_ROUNDS = 1000;

namespace detail {
// The frozen blocks of one write, thawed FREEZE_BATCH_BLOCKS per journal record: Add its spans in ascending order, then Flush. A block that cannot be
// thawed refuses the write (throws); a map retired meanwhile sets `retired` and ends the thawing.
struct ThawQueue {
    int fd;
    FreezeMap &map;
    std::array<uint64_t, XStoreTunables::FREEZE_BATCH_BLOCKS> blocks{};
    size_t count = 0;
    bool retired = false;
    void Add(uint64_t first, uint64_t last);
    void Flush();
};
[[noreturn]] void RefuseWrite(const FreezeMap &map, const char *why);
// True when `fd`'s file has no name left, or fstat fails.
[[nodiscard]] bool Unlinked(int fd);

// blocks(map, fn) calls fn(first, last) for the block spans the write touches, ascending.
template <class Blocks, class Take, class Drop, class Removed>
[[nodiscard]] bool LockThawed(const std::string &data_path, int fd, uint16_t row_length, Blocks &&blocks, Take &&take, Drop &&drop, Removed &&removed) {
    take();
    if (!FreezeRegistry::Any()) [[likely]] return true;
    for (int round = 1;; ++round) {
        const std::shared_ptr<FreezeMap> map = MapFor(data_path);   // under the writer's lock, every round (F2)
        if (!map || (!map->failed() && map->FrozenCount() == 0)) return true;
        if (map->failed()) {
            drop();
            RefuseWrite(*map, "the file is failed (cold-block compression fail-stop); writes are refused until a restart");
        }
        if (!LayoutMatches(*map, row_length)) {
            drop();
            RefuseWrite(*map, "its freeze map has another row length");
        }
        bool frozen = false;
        blocks(*map, [&](uint64_t first, uint64_t last) { frozen = frozen || map->NextFrozenAtOrAfter(first, last + 1) < map->block_count(); });
        if (!frozen) return true;
        drop();
        if (Unlinked(fd)) return false;   // after MapFor: a descriptor still linked here means the map is its own file's
        if (round == LOCK_THAWED_MAX_ROUNDS) RefuseWrite(*map, "freezes or removals kept slipping in between its thaw and its lock");
        ThawQueue queue{.fd = fd, .map = *map};
        blocks(*map, [&](uint64_t first, uint64_t last) { queue.Add(first, last); });
        queue.Flush();
        if (queue.retired && removed()) return false;
        take();
    }
}
}  // namespace detail

// The rows at `byte_offsets` (ascending, duplicates allowed; uint64_t or unsigned long long), `row_length` bytes each.
template <class Offset, class Take, class Drop, class Removed>
[[nodiscard]] bool LockThawedRows(const std::string &data_path, int fd, const Offset *byte_offsets, size_t count, uint16_t row_length, Take &&take,
                                  Drop &&drop, Removed &&removed) {
    return detail::LockThawed(
        data_path, fd, row_length,
        [&](const FreezeMap &map, auto &&fn) {
            const Geometry &g = map.geometry();   // == row_length (checked before this runs)
            uint64_t last_block = ~uint64_t{0};
            for (size_t i = 0; i < count; ++i) {
                const uint64_t block = g.BlockOfRow(static_cast<uint64_t>(byte_offsets[i]) / row_length);
                if (block != last_block) fn(block, block);
                last_block = block;
            }
        },
        take, drop, removed);
}

// The bytes [begin, end) (a range delete).
template <class Take, class Drop, class Removed>
[[nodiscard]] bool LockThawedBytes(const std::string &data_path, int fd, uint64_t begin, uint64_t end, uint16_t row_length, Take &&take, Drop &&drop,
                                   Removed &&removed) {
    return detail::LockThawed(
        data_path, fd, row_length,
        [&](const FreezeMap &map, auto &&fn) {
            if (end <= begin) return;
            const Geometry &g = map.geometry();
            fn(g.BlockOfRow(begin / row_length), g.BlockOfRow((end - 1) / row_length));
        },
        take, drop, removed);
}

// ---- start-up and removal (Task 7) ----

// The year a file name's stem stands for, as the server writes year files: digits, no leading zero, an unsigned short; nullopt for any other name.
[[nodiscard]] std::optional<unsigned short> YearOfStem(std::string_view stem);

// Start-up, per database directory, before the WAL is replayed and before anything reads or writes a year: opens the freeze state of every year that
// has a .frz or a .fjr (of every year when the directory has frozen.marker): loads the .frz, rebuilds it from the blocks when it is damaged, or missing
// under the marker, and redoes the journal. A year this cannot be done for is FAILED (D1: writers refused, checkpointer poisoned, journal kept): the
// data file cannot be opened, is shorter than a row although it has a .frz or a journal, cannot be read for the rebuild, or its journal cannot be
// redone. Freeze files of a year with no data file are deleted (RemoveYearFreezeFiles). A directory with neither marker nor freeze file has no year
// opened. row_length 0: the .CFG cannot be read, so every such year is failed; with config_missing (there is no .CFG: the database counts as removed)
// only a year with a journal is. `year_path(year)` must return exactly the string the rest of the server uses for that year's file
// (CachedYearFilePath(db_base_path, year)): the registry and the range locks are keyed by it. Returns the number of years opened. Throws when the
// directory cannot be listed (the database's frozen blocks would be unknown, so start-up must not go on), unless it is a lost+found that may not even be
// searched.
size_t OpenDatabaseDir(const std::string &db_dir, uint16_t row_length, const std::function<std::string(unsigned short year)> &year_path,
                       bool config_missing = false);

// Deletes <year>.fjr, .frz and .frz.tmp of a year whose data file has been unlinked, durably (directory fsync); the journal is emptied first, so one
// that cannot be unlinked holds nothing to redo. No operation of the year's map may be in progress or start (the caller retired it, or there is
// none). False: a step failed; the path is then fail-stopped, and no file is created again under it until a restart.
[[nodiscard]] bool RemoveYearFreezeFiles(const std::string &data_path);

}  // namespace xstore::frozen
