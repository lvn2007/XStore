#include "include/XStore/XStore_FrozenFile.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <new>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

#include <spdlog/spdlog.h>

#include "include/DataStructs/FileRangeLock.h"
#include "include/XStore/XStore_Crc32c.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_WalCheckpoint.h"
#include "include/XStore/XStore_WalRing.h"

namespace xstore::frozen {
namespace {

constexpr size_t PAGE_BYTES = 4096;

std::atomic<unsigned> min_saving_percent{XStoreTunables::FREEZE_MIN_SAVING_PERCENT};
std::atomic<uint8_t> offered_methods{ALL_METHODS};

std::function<void(Step)> &Hook() {
    static std::function<void(Step)> hook;
    return hook;
}
std::function<bool(FaultPoint)> &FaultHook() {
    static std::function<bool(FaultPoint)> hook;
    return hook;
}
// True: the test wants this call to fail (errno = EIO) and the caller skips it.
bool Fail(FaultPoint point) {
    if (!FaultHook() || !FaultHook()(point)) return false;
    errno = EIO;
    return true;
}

// *written (when given): how many bytes reached the file, also on failure.
bool PwriteAll(int fd, const char *bytes, size_t length, uint64_t offset, size_t *written = nullptr) {
    size_t done = 0;
    while (done < length) {
        const ssize_t n = pwrite(fd, bytes + done, length - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            if (written != nullptr) *written = done;
            return false;
        }
        done += static_cast<size_t>(n);
    }
    if (written != nullptr) *written = done;
    return true;
}

// *short_read (when given) tells a file that ends early (EIO) from an I/O error.
bool PreadAll(int fd, char *bytes, size_t length, uint64_t offset, bool *short_read = nullptr) {
    size_t done = 0;
    while (done < length) {
        const ssize_t n = pread(fd, bytes + done, length - done, static_cast<off_t>(offset + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        if (n == 0) {
            if (short_read != nullptr) *short_read = true;
            errno = EIO;   // the file is shorter than its header says
            return false;
        }
        done += static_cast<size_t>(n);
    }
    return true;
}

bool Punch(int fd, uint64_t offset, uint64_t length) {
    return length == 0 || fallocate64(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, static_cast<off64_t>(offset), static_cast<off64_t>(length)) == 0;
}

constexpr char ZERO_PAGE[PAGE_BYTES] = {};

bool IsZeroPage(const char *p) { return std::memcmp(p, ZERO_PAGE, PAGE_BYTES) == 0; }

bool WriteZeros(int fd, uint64_t offset, uint64_t length) {
    for (uint64_t pos = 0; pos < length; pos += PAGE_BYTES) {
        if (!PwriteAll(fd, ZERO_PAGE, static_cast<size_t>(std::min<uint64_t>(PAGE_BYTES, length - pos)), offset + pos)) return false;
    }
    return true;
}

// Bytes from `offset` to the first page boundary of the file (0 when `offset` is on one), at most `length`.
size_t HeadBytes(uint64_t offset, size_t length) { return std::min<size_t>(length, (PAGE_BYTES - offset % PAGE_BYTES) % PAGE_BYTES); }

// The bytes from `offset` through the end of the file page that holds byte `offset + bytes - 1` (0 for no bytes), at most `limit`.
size_t PageSpan(uint64_t offset, size_t bytes, size_t limit) {
    if (bytes == 0) return 0;
    return static_cast<size_t>(std::min<uint64_t>(limit, (offset + bytes + PAGE_BYTES - 1) / PAGE_BYTES * PAGE_BYTES - offset));
}

// Writes `bytes` page by page of the FILE: the partial pages at both ends are always written (they belong to the neighbours too); runs of whole
// zero pages are punched (kPunch), left alone (kSkip: the caller knows they already read as zeros), or punched with zeros written where the punch
// fails (kPunchOrZero: only for pages that are allocated already, so neither way needs a new block).
enum class ZeroPages { kPunch, kSkip, kPunchOrZero };
bool WritePages(int fd, uint64_t offset, const char *bytes, size_t length, ZeroPages zero_pages) {
    const size_t head = HeadBytes(offset, length);
    if (head != 0 && !PwriteAll(fd, bytes, head, offset)) return false;
    size_t pos = head;
    while (pos + PAGE_BYTES <= length) {
        const bool zero = IsZeroPage(bytes + pos);
        size_t run_end = pos + PAGE_BYTES;
        while (run_end + PAGE_BYTES <= length && IsZeroPage(bytes + run_end) == zero) run_end += PAGE_BYTES;
        const bool ok = !zero ? PwriteAll(fd, bytes + pos, run_end - pos, offset + pos)
                              : zero_pages == ZeroPages::kSkip || Punch(fd, offset + pos, run_end - pos) ||
                                    (zero_pages == ZeroPages::kPunchOrZero && WriteZeros(fd, offset + pos, run_end - pos));
        if (!ok) return false;
        pos = run_end;
    }
    return pos >= length || PwriteAll(fd, bytes + pos, length - pos, offset + pos);
}

// Best effort: the runs of whole zero pages among `bytes` become holes (they read as zeros either way); the partial pages at the ends are left.
void PunchZeroPages(int fd, uint64_t offset, const char *bytes, size_t length) {
    size_t pos = HeadBytes(offset, length);
    while (pos + PAGE_BYTES <= length) {
        size_t run_end = pos;
        while (run_end + PAGE_BYTES <= length && IsZeroPage(bytes + run_end)) run_end += PAGE_BYTES;
        if (run_end == pos) {
            pos += PAGE_BYTES;
            continue;
        }
        (void)Punch(fd, offset + pos, run_end - pos);
        pos = run_end;
    }
}

// ---- the journal: records one after the other ----
// A freeze writes one record into an empty journal. A thaw appends its record after the live ones (the thaws still waiting for SettlePendingThaws), so the
// file is a sequence of whole records, optionally followed by a torn one that was never acknowledged.

constexpr uint32_t JOURNAL_MAGIC = 0x334A5246;   // 'FRJ3'
constexpr uint32_t JOURNAL_MAX_BLOCKS = 64;      // what the reader accepts, whatever the writer's batch size is
static_assert(XStoreTunables::FREEZE_BATCH_BLOCKS <= JOURNAL_MAX_BLOCKS);
enum class Kind : uint32_t { kFreeze = 1, kThaw = 2 };

struct JournalHeader {
    uint32_t magic = JOURNAL_MAGIC;
    uint32_t kind = 0;
    uint32_t count = 0;        // blocks in the record
    uint32_t row_length = 0;   // the layout of the data file the record was written for: a record is never applied to a file of another layout
    uint64_t total_rows = 0;   // (a widened year). A removed and re-created year with the same row length and row count passes this check and the
                               // image checks: only the orphan deletion of Task 7 (F4) keeps an old record away from it.
    uint64_t length = 0;       // of the bytes that follow: `count` entries, then each block's bytes in entry order
    uint32_t crc = 0;          // over this header (crc = 0) then those bytes
    uint32_t reserved = 0;
};
static_assert(sizeof(JournalHeader) == 40);

struct JournalEntry {
    uint64_t block = 0;
    uint64_t sequence = 0;
    uint64_t length = 0;   // of the block's bytes: its image (freeze) or its raw rows (thaw)
};
static_assert(sizeof(JournalEntry) == 24);

struct JournalBlock {
    uint64_t block = 0;
    uint64_t sequence = 0;
    std::string_view bytes;
};

uint32_t JournalCrcStart(JournalHeader header) {
    header.crc = 0;
    return Crc32cUpdate(Crc32cInit(), &header, sizeof header);
}

std::string JournalPath(const std::string &data_path) {
    std::string frz = FreezeMap::FrzPath(data_path);   // ".../2023.frz" -> ".../2023.fjr"
    frz.replace(frz.size() - 3, 3, "fjr");
    return frz;
}

// No block of this map has more bytes than this (a thaw stores a whole block of raw rows).
uint64_t MaxBlockBytes(const FreezeMap &map) { return map.geometry().rows_per_part * map.geometry().row_length; }

// Never copied or moved once read: `blocks` points into `bytes`.
struct JournalRecord {
    JournalRecord() = default;
    JournalRecord(const JournalRecord &) = delete;
    JournalRecord &operator=(const JournalRecord &) = delete;
    Kind kind = Kind::kFreeze;
    uint64_t total_rows = 0;
    uint32_t row_length = 0;
    std::string bytes;
    std::vector<JournalBlock> blocks;
};

// kTorn: the content is not a whole record (size or checksum): safe to discard. kReadError: the content could not be read, and kTooLong: counts or
// lengths no record of this file has (nothing is allocated for it): NOT safe to discard (it may be the only copy of a block's rows).
enum class JournalState { kEmpty, kTorn, kRecord, kReadError, kTooLong };
// The record at `offset` of a journal of `size` bytes. *consumed (when given): its whole length once the header says one that fits the file, also for a
// record whose checksum fails (so that the caller can tell a torn last record from damage in the middle).
JournalState ReadRecord(int fd, uint64_t size, uint64_t max_block, JournalRecord &record, uint64_t offset = 0, uint64_t *consumed = nullptr) {
    if (size <= offset) return JournalState::kEmpty;
    JournalHeader header;
    const uint64_t available = size - offset;
    if (available < sizeof header) return JournalState::kTorn;
    if (!PreadAll(fd, reinterpret_cast<char *>(&header), sizeof header, offset)) return JournalState::kReadError;
    // The length must fit the file (`available - 40`, never `40 + length`, which can wrap) and its blocks before anything is allocated.
    if (header.magic != JOURNAL_MAGIC || (header.kind != 1 && header.kind != 2) || available - sizeof header < header.length) return JournalState::kTorn;
    if (header.count == 0 || header.count > JOURNAL_MAX_BLOCKS || header.length > header.count * (sizeof(JournalEntry) + max_block)) {
        return JournalState::kTooLong;
    }
    if (consumed != nullptr) *consumed = sizeof header + header.length;
    record.bytes.assign(static_cast<size_t>(header.length), '\0');
    if (!PreadAll(fd, record.bytes.data(), record.bytes.size(), offset + sizeof header)) return JournalState::kReadError;
    if (Crc32cFinal(Crc32cUpdate(JournalCrcStart(header), record.bytes.data(), record.bytes.size())) != header.crc) return JournalState::kTorn;
    const std::string_view payload(record.bytes);
    size_t at = header.count * sizeof(JournalEntry);
    if (at > payload.size()) return JournalState::kTooLong;
    record.blocks.clear();
    for (uint32_t i = 0; i < header.count; ++i) {
        JournalEntry entry;
        std::memcpy(&entry, payload.data() + i * sizeof entry, sizeof entry);
        if (entry.length > payload.size() - at) return JournalState::kTooLong;
        record.blocks.push_back({entry.block, entry.sequence, payload.substr(at, static_cast<size_t>(entry.length))});
        at += static_cast<size_t>(entry.length);
    }
    if (at != payload.size()) return JournalState::kTooLong;
    record.kind = static_cast<Kind>(header.kind);
    record.total_rows = header.total_rows;
    record.row_length = header.row_length;
    return JournalState::kRecord;
}

// Every record of the journal, in order. The state of the first one decides as for a single record (kEmpty, kTorn: nothing to redo, kReadError, kTooLong:
// not safe to discard). After a whole record, whatever is not a whole record is a torn tail (*torn_tail): its thaw was never acknowledged and its data
// never written, so it is dropped. Not a tail, so kTooLong (kept, the file fails): a record whose checksum fails and that is followed by a whole one.
JournalState ReadRecords(int fd, uint64_t size, uint64_t max_block, std::vector<std::unique_ptr<JournalRecord>> &records, bool *torn_tail) {
    records.clear();
    if (torn_tail != nullptr) *torn_tail = false;
    if (size == 0) return JournalState::kEmpty;
    uint64_t offset = 0;
    while (offset < size) {
        auto record = std::make_unique<JournalRecord>();
        uint64_t consumed = 0;
        const JournalState state = ReadRecord(fd, size, max_block, *record, offset, &consumed);
        if (state == JournalState::kRecord) {
            offset += consumed;
            records.push_back(std::move(record));
            continue;
        }
        if (records.empty()) return state;   // the first record: as a single one
        if (state == JournalState::kTorn) {
            if (consumed != 0 && offset + consumed < size) {   // complete by its length, wrong checksum, and bytes follow: damage unless they are garbage too
                JournalRecord next;
                if (ReadRecord(fd, size, max_block, next, offset + consumed) == JournalState::kRecord) return JournalState::kTooLong;
            }
            if (torn_tail != nullptr) *torn_tail = true;
            return JournalState::kRecord;
        }
        return state;
    }
    return JournalState::kRecord;
}

JournalState JournalRead(const FreezeMap &map, std::vector<std::unique_ptr<JournalRecord>> &records, bool &torn_tail) {
    if (Fail(FaultPoint::kJournalRead)) return JournalState::kReadError;
    const int fd = open(JournalPath(map.data_path()).c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return errno == ENOENT ? JournalState::kEmpty : JournalState::kReadError;
    struct stat st {};
    JournalState state = JournalState::kReadError;
    try {
        if (fstat(fd, &st) == 0) state = ReadRecords(fd, static_cast<uint64_t>(st.st_size), MaxBlockBytes(map), records, &torn_tail);
    } catch (const std::bad_alloc &) {
        errno = ENOMEM;
    }
    const int err = errno;
    close(fd);
    errno = err;
    return state;
}

// kNotWritten: no whole record can exist (the file was truncated back, or is shorter than its header says, so it reads as torn). kSyncFailed: the
// whole record was written but its fdatasync or the directory fsync failed: it may reach the disk later, and a retried sync may lie, so the caller
// fail-stops (writers let into the block could be overwritten by its redo). kLiveRecord: the journal already holds a record that was never redone
// (or cannot be read): it is left exactly as it is and the caller fail-stops.
enum class JournalWriteResult { kOk, kNotWritten, kSyncFailed, kLiveRecord };
// append_at: where the record goes. 0: the journal must be empty (or hold only a torn leftover); more: the end of the live thaw records, and the file is
// exactly that long. *end (when given): the end of the written record.
JournalWriteResult JournalWrite(const FreezeMap &map, Kind kind, std::span<const JournalBlock> blocks, uint64_t append_at = 0, uint64_t *end = nullptr) {
    (void)walring::Checkpointer::Instance();   // constructed (its first use allocates) before a fail-stop could need it
    // Built before the file is touched: nothing allocates once a whole record is on disk.
    const std::string path = JournalPath(map.data_path());
    const std::string dir = std::filesystem::path(path).parent_path().string();
    int fd = open(path.c_str(), O_RDWR | O_CLOEXEC);   // never O_TRUNC: look first
    if (fd < 0 && errno == ENOENT) {
        map.set_journal_synced(false);   // a new directory entry
        fd = open(path.c_str(), O_RDWR | O_CREAT | O_CLOEXEC, 0644);
    }
    if (fd < 0) return JournalWriteResult::kNotWritten;
    const auto finish = [&fd](JournalWriteResult result) {
        const int err = errno;
        if (fd >= 0) close(fd);
        fd = -1;
        errno = err;
        return result;
    };
    // What a std::bad_alloc means at each point: whether a whole record can be on disk (the caller then fail-stops).
    JournalWriteResult no_memory = JournalWriteResult::kNotWritten;
    try {
        struct stat st {};
        if (fstat(fd, &st) != 0) return finish(JournalWriteResult::kLiveRecord);
        if (append_at != 0) {   // after the live records: the file must be exactly as long as they are
            if (static_cast<uint64_t>(st.st_size) != append_at) return finish(JournalWriteResult::kLiveRecord);
        } else if (st.st_size != 0) {   // normally empty: one fstat is all the common case pays
            no_memory = JournalWriteResult::kLiveRecord;
            JournalRecord old;
            const JournalState state = Fail(FaultPoint::kJournalRead) ? JournalState::kReadError
                                                                      : ReadRecord(fd, static_cast<uint64_t>(st.st_size), MaxBlockBytes(map), old);
            if (state != JournalState::kTorn) return finish(JournalWriteResult::kLiveRecord);
            if (ftruncate(fd, 0) != 0) return finish(JournalWriteResult::kNotWritten);
            no_memory = JournalWriteResult::kNotWritten;
        }
        JournalHeader header;
        header.kind = static_cast<uint32_t>(kind);
        header.count = static_cast<uint32_t>(blocks.size());
        header.row_length = map.geometry().row_length;
        header.total_rows = map.total_rows();
        std::array<JournalEntry, JOURNAL_MAX_BLOCKS> entries;
        const size_t table = blocks.size() * sizeof(JournalEntry);
        header.length = table;
        for (size_t i = 0; i < blocks.size(); ++i) {
            entries[i] = {blocks[i].block, blocks[i].sequence, blocks[i].bytes.size()};
            header.length += blocks[i].bytes.size();
        }
        uint32_t crc = Crc32cUpdate(JournalCrcStart(header), entries.data(), table);
        for (const JournalBlock &b : blocks) crc = Crc32cUpdate(crc, b.bytes.data(), b.bytes.size());
        header.crc = Crc32cFinal(crc);
        bool written = PwriteAll(fd, reinterpret_cast<const char *>(&header), sizeof header, append_at) && !Fail(FaultPoint::kJournalWrite) &&
                       PwriteAll(fd, reinterpret_cast<const char *>(entries.data()), table, append_at + sizeof header);
        uint64_t at = append_at + sizeof header + table;
        for (const JournalBlock &b : blocks) {
            written = written && PwriteAll(fd, b.bytes.data(), b.bytes.size(), at);
            at += b.bytes.size();
        }
        if (!written) {
            const int err = errno;
            if (ftruncate(fd, static_cast<off_t>(append_at)) != 0) {}   // best effort: a torn leftover is harmless (it reads as torn), this only tidies it
            errno = err;
            return finish(JournalWriteResult::kNotWritten);
        }
        if (end != nullptr) *end = at;
        no_memory = JournalWriteResult::kSyncFailed;   // the record is whole
        if (Fail(FaultPoint::kJournalSync) || fdatasync(fd) != 0) return finish(JournalWriteResult::kSyncFailed);
        finish(JournalWriteResult::kOk);
        if (map.journal_synced()) return JournalWriteResult::kOk;
        if (Fail(FaultPoint::kJournalSync) || !walring::FsyncDirectory(dir)) return JournalWriteResult::kSyncFailed;
        map.set_journal_synced(true);
        return JournalWriteResult::kOk;
    } catch (const std::bad_alloc &) {
        errno = ENOMEM;
        return finish(no_memory);
    }
}

// Durable on return, and called while the block's WRITE lock is still held. A clear that was not durable could let a crash redo an old record: a
// completed thaw redone after a later write put new, acknowledged rows (and a checkpoint advanced the WAL past them) into the same block would overwrite
// them with the pre-write rows, and nothing could replay them. tests/crashsim/freeze_run.py shows it: a build without this sync loses rows.
bool JournalClear(const std::string &data_path) {
    if (Fail(FaultPoint::kJournalClear)) return false;
    const int fd = open(JournalPath(data_path).c_str(), O_WRONLY | O_CLOEXEC);
    if (fd < 0) return errno == ENOENT;
    const bool ok = ftruncate(fd, 0) == 0 && fsync(fd) == 0;
    const int err = errno;
    close(fd);
    errno = err;
    return ok;
}

// A read-only descriptor would fail only after the journal record is durable (a fail-stop): refuse it before.
bool Writable(int fd) {
    const int flags = fcntl(fd, F_GETFL);
    return flags >= 0 && (flags & O_ACCMODE) != O_RDONLY;
}

// ---- failure handling (D1) ----

std::string BlockLabel(uint64_t block) { return block == FreezeMap::NO_BLOCK ? std::string("(whole file)") : "block " + std::to_string(block); }

void FailStop(FreezeMap &map, uint64_t block, const char *what, int err) {
    if (err == 0) err = EIO;
    // Both before the caller releases the block's lock: writers of the file are refused from here on, and no ring record whose apply fails from here
    // on can be trimmed (a restart replays it after the journal is redone). The poison FIRST: a writer of another block, which waits for no lock of
    // this operation, refuses its record as soon as it sees the map failed.
    try {
        walring::Checkpointer::Instance().ReportRealError(what, map.data_path(), err);   // stores the flag before it logs (and can allocate)
    } catch (const std::bad_alloc &) {
    }
    Reached(Step::kPoisonStored);
    if (!map.MarkFailed()) return;   // atomics only
    try {
        spdlog::critical("[FREEZE] - {} failed for {} of {} (errno {}: {}). The file is FAILED until a restart, which redoes its journal: its "
                         "writers, freezes and thaws are refused and the WAL checkpointer is poisoned.",
                         what, BlockLabel(block), map.data_path(), err, std::strerror(err));
    } catch (const std::bad_alloc &) {   // only the log line is lost
    }
}

bool ClearOrFailStop(FreezeMap &map, uint64_t block, const char *what) {
    if (JournalClear(map.data_path())) return true;
    FailStop(map, block, what, errno);
    return false;
}

// A freeze or thaw removes the .frz instead of rewriting it: the file is a cache of the blocks, and start-up rebuilds a missing one under
// frozen.marker. It must be durably gone before the journal is cleared (one that survived would read a new image as rows, or a thawed block's rows
// as a damaged image), so a failure is fail-stop. Nothing to do when this map removed it and has not saved since.
bool RemoveFrzForCommit(FreezeMap &map, uint64_t block) {
    if (map.frz_removed()) return true;
    if (!Fail(FaultPoint::kCommitRemove) && map.EnsureMarker() && map.RemoveFrz()) return true;
    FailStop(map, block, "freeze map removal", errno);
    return false;
}

// ---- applying a record to the data file: shared by the operations and by recovery ----

enum class Applied { kOk, kWriteFailed, kSyncFailed };

// The image of one block and the punch behind it. The caller syncs (SyncData) once for every block it wrote.
// *image_written (when given): how much of the image reached the file, all of it once the punch is reached.
Applied WriteImage(int fd, const Geometry &g, uint64_t block, std::string_view image, size_t *image_written = nullptr) {
    size_t written = 0;
    const auto report = [&](Applied applied) {
        if (image_written != nullptr) *image_written = written;
        return applied;
    };
    const uint64_t offset = g.ByteOffset(block), length = g.ByteLength(block);
    if (Fail(FaultPoint::kDataWrite)) return report(Applied::kWriteFailed);
    if (Fail(FaultPoint::kPartialWrite)) {   // the first half of the image reaches the file, then the write fails
        if (PwriteAll(fd, image.data(), image.size() / 2, offset, &written)) errno = EIO;
        return report(Applied::kWriteFailed);
    }
    if (!PwriteAll(fd, image.data(), image.size(), offset, &written)) return report(Applied::kWriteFailed);
    Reached(Step::kDataWritten);
    if (Fail(FaultPoint::kPunch) || !Punch(fd, offset + image.size(), length - image.size())) return report(Applied::kWriteFailed);
    Reached(Step::kHolePunched);
    return report(Applied::kOk);
}

bool SyncData(int fd) { return !Fail(FaultPoint::kDataSync) && fdatasync(fd) == 0; }

// `image_size`: the length of the image the block holds (0 for a redo, which has no undo). The pages it spans are allocated, and they are written
// densely, zeros included, so that an undo can put the image back without a new block; the rest of the block is written sparse. Once the rows are
// synced the zero pages of the span are punched (best effort).
Applied WriteThawRows(int fd, const Geometry &g, uint64_t block, std::string_view raw, size_t image_size) {
    if (Fail(FaultPoint::kDataWrite)) return Applied::kWriteFailed;
    const bool partial = Fail(FaultPoint::kPartialWrite);   // the first half of the rows reaches the file, then the write fails
    const size_t length = partial ? raw.size() / 2 : raw.size();
    const uint64_t offset = g.ByteOffset(block);
    const size_t dense = std::min(length, PageSpan(offset, image_size, raw.size()));
    if (!PwriteAll(fd, raw.data(), dense, offset) || !WritePages(fd, offset + dense, raw.data() + dense, length - dense, ZeroPages::kPunch)) {
        return Applied::kWriteFailed;
    }
    if (partial) {
        errno = EIO;
        return Applied::kWriteFailed;
    }
    Reached(Step::kDataWritten);
    return Applied::kOk;
}

// The zero pages of the image's span, punched once the rows are synced (best effort).
void PunchThawZeros(int fd, const Geometry &g, uint64_t block, std::string_view raw, size_t image_size) {
    const uint64_t offset = g.ByteOffset(block);
    PunchZeroPages(fd, offset, raw.data(), std::min(raw.size(), PageSpan(offset, image_size, raw.size())));
}

Applied ApplyThaw(int fd, const Geometry &g, uint64_t block, std::string_view raw, size_t image_size) {
    const Applied written = WriteThawRows(fd, g, block, raw, image_size);
    if (written != Applied::kOk) return written;
    if (!SyncData(fd)) return Applied::kSyncFailed;
    PunchThawZeros(fd, g, block, raw, image_size);
    return Applied::kOk;
}

// A freeze that failed part-way: the raw rows go back over what it changed, and it runs when the disk is likely full, so it needs no new block.
// Up to the end of the image write's last page every page is allocated (the image reached it), so it is restored with its zero pages punched, or
// written as zeros where the punch fails (a filesystem that cannot punch is a likely reason to be here). An image write that stopped short touched
// nothing after it. After a whole image only a failed punch may have changed the rest: its non-zero pages are written back, which needs space only
// for pages that punch freed before it failed.
bool UndoFreeze(int fd, const Geometry &g, uint64_t block, const std::string &raw, size_t image_size, size_t image_written) {
    if (Fail(FaultPoint::kRestoreWrite)) return false;
    const uint64_t offset = g.ByteOffset(block);
    const size_t span = PageSpan(offset, image_written, raw.size());
    const size_t rest = image_written < image_size ? raw.size() : span;
    return WritePages(fd, offset, raw.data(), span, ZeroPages::kPunchOrZero) &&
           WritePages(fd, offset + rest, raw.data() + rest, raw.size() - rest, ZeroPages::kSkip) && fdatasync(fd) == 0;
}

// A thaw that failed part-way: the image goes back (the map still says frozen with its length; the bytes after it are never read). ApplyThaw wrote
// the image's pages densely, so they are all still allocated: putting the image back needs no new block.
bool UndoThaw(int fd, const Geometry &g, uint64_t block, const std::string &image) {
    if (Fail(FaultPoint::kRestoreWrite) || !PwriteAll(fd, image.data(), image.size(), g.ByteOffset(block))) return false;
    Punch(fd, g.ByteOffset(block) + image.size(), g.ByteLength(block) - image.size());   // best effort: only gives the pages back
    return fdatasync(fd) == 0;
}

// After the data file is synced: publish the freezes, make sure the .frz is gone, clear the journal, then publish the thaws (D1: SetRaw only after
// the clear). False: fail-stopped.
bool Commit(FreezeMap &map, Kind kind, std::span<const JournalBlock> blocks) {
    if (kind == Kind::kFreeze) {
        for (const JournalBlock &b : blocks) map.SetFrozen(b.block, static_cast<uint32_t>(b.bytes.size()), b.sequence);
    }
    if (!RemoveFrzForCommit(map, blocks.front().block)) return false;
    Reached(Step::kMapSaved);
    if (!ClearOrFailStop(map, blocks.front().block, kind == Kind::kFreeze ? "freeze journal clear" : "thaw journal clear")) return false;
    if (kind == Kind::kThaw) {
        for (const JournalBlock &b : blocks) map.SetRaw(b.block, b.sequence);
    }
    return true;
}

// The deferred half of the thaws whose journal records are live (FreezeMap::PendingThaws): their raw rows are synced, the .frz is durably gone, and
// the journal is cleared. The three have the order of a thaw that did them itself (Commit): a clear that came first could let a crash redo nothing
// over rows that are not on disk, and a .frz that survived the clear would read raw rows as an image. op_mutex held. False: fail-stopped.
// Why a thaw may leave this to the checkpointer: no WAL record that wrote into a thawed block is trimmed (and no direct write is acknowledged) before
// the checkpointer or the direct path has settled the file (walring::SettleThawsOf), so a restart that redoes the records replays those writes after.
bool SettleLocked(FreezeMap &map) {
    if (map.PendingThaws() == 0) return true;
    try {   // D1: the records are live, so running out of memory here fails the file (and poisons the checkpointer), as in every step after a record
        if (Fail(FaultPoint::kDataSync) || !walring::Checkpointer::Instance().SyncDataFileOnce(map.data_path())) {
            FailStop(map, FreezeMap::NO_BLOCK, "thaw data sync", errno);
            return false;
        }
        Reached(Step::kDataSynced);
        if (!RemoveFrzForCommit(map, FreezeMap::NO_BLOCK)) return false;
        Reached(Step::kMapSaved);
        if (!ClearOrFailStop(map, FreezeMap::NO_BLOCK, "thaw journal clear")) return false;
        map.ClearPendingThaws();
        return true;
    } catch (const std::bad_alloc &) {
        FailStop(map, FreezeMap::NO_BLOCK, "thaw settle (out of memory)", ENOMEM);
        return false;
    }
}

// F4: every reader of a damaged block lands here: counted, and at most one line a minute for the whole process.
std::atomic<uint64_t> damaged_block_reads{0};
std::atomic<uint64_t> materialized_blocks{0};
std::atomic<uint64_t> partial_blocks{0};
std::atomic<int64_t> last_damaged_log_ns{0};
void ReportDamaged(const FreezeMap &map, uint64_t block, const char *why) {
    damaged_block_reads.fetch_add(1, std::memory_order_relaxed);
    const int64_t now = std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch()).count();
    constexpr int64_t MINUTE_NS = 60'000'000'000;
    int64_t last = last_damaged_log_ns.load(std::memory_order_relaxed);
    do {
        if (last != 0 && now - last < MINUTE_NS) return;
    } while (!last_damaged_log_ns.compare_exchange_weak(last, now, std::memory_order_relaxed));
    spdlog::error("[FREEZE] - Frozen block {} of {} is damaged ({}): its rows read as absent; further damaged blocks are not logged for a minute",
                  block, map.data_path(), why);
}

// F1: the image length comes from the map, which took it from disk. A length out of bounds or an image cut short by the end of the file is damage;
// a read error is a failure.
BlockRead ReadImage(int fd, const FreezeMap &map, uint64_t block, std::string &image) {
    const uint64_t length = map.FrozenLength(block);
    if (length < BLOCK_HEADER_BYTES || length > map.geometry().ByteLength(block)) {
        ReportDamaged(map, block, "image length out of bounds");
        return BlockRead::kDamaged;
    }
    image.resize(static_cast<size_t>(length));
    bool short_read = false;
    if (PreadAll(fd, image.data(), image.size(), map.geometry().ByteOffset(block), &short_read)) return BlockRead::kOk;
    if (!short_read) return BlockRead::kFailed;
    ReportDamaged(map, block, "image cut short by the end of the file");
    return BlockRead::kDamaged;
}

BlockRead DecodeImage(const FreezeMap &map, uint64_t block, const std::string &image, std::string &raw, uint32_t row_limit = 0) {
    raw.resize(static_cast<size_t>(map.geometry().ByteLength(block)));
    switch (DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), static_cast<uint32_t>(map.geometry().RowCount(block)), raw.data(), nullptr, nullptr,
                        row_limit)) {
        case DecodeStatus::kOk: return BlockRead::kOk;
        case DecodeStatus::kNoMemory: errno = ENOMEM; return BlockRead::kFailed;
        case DecodeStatus::kNotFrozen: ReportDamaged(map, block, "no image where the map has one"); return BlockRead::kDamaged;
        case DecodeStatus::kCorrupt: break;
    }
    ReportDamaged(map, block, "image corrupt");
    return BlockRead::kDamaged;
}

}  // namespace

std::atomic<bool> &ReadAllocationThrows() {
    static std::atomic<bool> throws{false};
    return throws;
}

void SetStepHookForTests(std::function<void(Step)> hook) { Hook() = std::move(hook); }
void Reached(Step step) {
    if (Hook()) Hook()(step);
}
void SetFaultHookForTests(std::function<bool(FaultPoint)> hook) { FaultHook() = std::move(hook); }

bool WriteSparse(int fd, uint64_t offset, const char *bytes, size_t length) { return WritePages(fd, offset, bytes, length, ZeroPages::kPunch); }

void SetReadAllocationThrowsForTests(bool throws) { ReadAllocationThrows().store(throws, std::memory_order_relaxed); }

// No memory for the image or the rows is kFailed (ENOMEM), never an exception: background readers (the indexer pass, the WAL writer's read-back,
// the rebuilds, the bitmap build) have no catch, and a bad_alloc there would end the process.
BlockRead ReadBlock(int fd, const FreezeMap &map, uint64_t block, std::string &raw, uint32_t row_limit) try {
    if (ReadAllocationThrows().load(std::memory_order_relaxed)) throw std::bad_alloc();
    thread_local std::string image;
    const BlockRead read = ReadImage(fd, map, block, image);
    return read != BlockRead::kOk ? read : DecodeImage(map, block, image, raw, row_limit);
} catch (const std::bad_alloc &) {
    errno = ENOMEM;
    return BlockRead::kFailed;
}

bool ReadBlockRaw(int fd, const FreezeMap &map, uint64_t block, std::string &raw) { return ReadBlock(fd, map, block, raw) == BlockRead::kOk; }

uint64_t DamagedBlockReads() { return damaged_block_reads.load(std::memory_order_relaxed); }

uint64_t MaterializedBlocksForTests() { return materialized_blocks.load(std::memory_order_relaxed); }
uint64_t PartialBlockDecodesForTests() { return partial_blocks.load(std::memory_order_relaxed); }

uint64_t NextBlockWithData(int fd, const FreezeMap &map, uint64_t block) {
    if (block >= map.block_count()) return map.block_count();
    const Geometry &g = map.geometry();
    const off_t data = lseek(fd, static_cast<off_t>(g.ByteOffset(block)), SEEK_DATA);
    if (data < 0) return errno == ENXIO ? map.block_count() : block;
    return std::max(block, g.BlockOfRow(static_cast<uint64_t>(data) / g.row_length));
}

void SetMinSavingPercent(unsigned percent) { min_saving_percent.store(percent, std::memory_order_relaxed); }
bool ParseMinSavingPercent(const char *text, unsigned &percent) {
    unsigned parsed = 0;
    if (text == nullptr || !walring::ParseMsKnob(text, parsed) || parsed < 5 || parsed > 90) return false;
    percent = parsed;
    return true;
}
void SetOfferedMethodsForTests(uint8_t methods) { offered_methods.store(methods, std::memory_order_relaxed); }
uint8_t OfferedMethods() { return offered_methods.load(std::memory_order_relaxed); }

double DefaultMinRatio() { return 100.0 / (100.0 - static_cast<double>(min_saving_percent.load(std::memory_order_relaxed))); }

bool ChooseImage(const std::string &raw, uint32_t row_count, uint64_t sequence, const Options &options, std::string &image, Method &method) {
    MethodChooser *chooser = options.chooser;
    const bool sample = chooser == nullptr || chooser->encoded % XStoreTunables::FREEZE_SAMPLE_EVERY == 0;
    std::string trial;
    bool found = false;
    for (const Method candidate : METHODS) {
        if ((options.methods & MethodBit(candidate)) == 0 || (!sample && candidate != chooser->current)) continue;
        if (!EncodeBlock(candidate, raw.data(), static_cast<uint32_t>(raw.size()), row_count, sequence, options.columns, trial,
                         chooser == nullptr ? nullptr : &chooser->hints)) {
            continue;
        }
        if (!found || trial.size() < image.size()) {
            image.swap(trial);
            method = candidate;
            found = true;
        }
    }
    if (chooser != nullptr) {
        ++chooser->encoded;
        if (sample && found) chooser->current = method;
    }
    return found;
}

void SaveAfterRun(FreezeMap &map) {
    std::lock_guard op(map.op_mutex());
    if (Fail(FaultPoint::kSave)) return;
    // Writers are live here, so a failed directory sync is the full fail-stop: the WAL checkpointer is poisoned before they are refused.
    if (Fail(FaultPoint::kSaveDirSync) || !map.SaveIfRemoved()) FailStop(map, FreezeMap::NO_BLOCK, "freeze map save", EIO);
}

namespace {

struct Prepared {
    FreezeItem *item = nullptr;
    std::string raw, image;
    uint64_t sequence = 0;
    bool done = false;   // item->result is final
    void Finish(FreezeResult result) {
        item->result = result;
        done = true;
    }
};

bool AllZero(const std::string &bytes) { return std::all_of(bytes.begin(), bytes.end(), [](char c) { return c == 0; }); }

// Compresses p.raw for p.sequence into p.image and checks that the image decodes back to it. kFrozen: ready to be committed.
FreezeResult Compress(const Geometry &g, const Options &options, Prepared &p) {
    const uint64_t block = p.item->block;
    if (!ChooseImage(p.raw, static_cast<uint32_t>(g.RowCount(block)), p.sequence, options, p.image, p.item->method) ||
        !ImageSavesEnough(p.image.size(), static_cast<uint32_t>(p.raw.size()), options.min_ratio)) {
        return FreezeResult::kNotCompressible;
    }
    // A self-check before the data file is touched: the image must decode to the rows it was made from.
    std::string check(p.raw.size(), '\0');
    if (DecodeBlock(p.image.data(), p.image.size(), static_cast<uint32_t>(p.raw.size()), static_cast<uint32_t>(g.RowCount(block)), check.data()) !=
            DecodeStatus::kOk || check != p.raw) {
        return FreezeResult::kError;
    }
    return FreezeResult::kFrozen;
}

// The rows and the sequence their image will carry, under a READ lock of the block only (a freeze or thaw of it needs the WRITE lock). kFrozen: go on.
FreezeResult ReadForFreeze(int fd, const FreezeMap &map, Prepared &p) {
    const Geometry &g = map.geometry();
    const uint64_t block = p.item->block;
    FileRangeLockGuard guard(map.data_path(), g.ByteOffset(block), g.ByteLength(block), FileRangeLock::LockType::READ);
    if (map.retired()) return FreezeResult::kRetired;
    if (map.failed()) return FreezeResult::kError;
    if (map.IsFrozen(block)) return FreezeResult::kAlreadyFrozen;
    p.raw.resize(static_cast<size_t>(g.ByteLength(block)));
    if (!PreadAll(fd, p.raw.data(), p.raw.size(), g.ByteOffset(block))) return FreezeResult::kError;
    if (AllZero(p.raw)) return FreezeResult::kNotCompressible;   // already free
    p.sequence = map.Sequence(block) + 1;
    return FreezeResult::kFrozen;
}

// Commits the blocks of `batch` that are not done: one WRITE lock over the whole batch's span and the op mutex, the checks again (another Freeze call
// or a writer may have been there since), one journal record, the images, one data sync, one commit. After a failed image write the blocks behind it
// stay not done, for the next call. Every call finishes at least one block.
void CommitBatch(int fd, FreezeMap &map, std::span<Prepared> batch, const Options &options) {
    const Geometry &g = map.geometry();
    const uint64_t first = batch.front().item->block, last = batch.back().item->block;
    const uint64_t begin = g.ByteOffset(first);
    // One lock over the span, never block by block: a scan holds READ locks over 4 MiB chunks.
    FileRangeLockGuard guard(map.data_path(), begin, g.ByteOffset(last) + g.ByteLength(last) - begin, FileRangeLock::LockType::WRITE);
    std::lock_guard op(map.op_mutex());

    std::array<Prepared *, XStoreTunables::FREEZE_BATCH_BLOCKS> ready;
    std::array<JournalBlock, XStoreTunables::FREEZE_BATCH_BLOCKS> entries;
    size_t count = 0;
    std::string now;
    for (Prepared &p : batch) {
        if (p.done) continue;
        const uint64_t block = p.item->block;
        if (map.retired()) { p.Finish(FreezeResult::kRetired); continue; }
        if (map.failed()) { p.Finish(FreezeResult::kError); continue; }
        if (map.IsFrozen(block)) { p.Finish(FreezeResult::kAlreadyFrozen); continue; }
        now.resize(static_cast<size_t>(g.ByteLength(block)));
        if (!PreadAll(fd, now.data(), now.size(), g.ByteOffset(block))) { p.Finish(FreezeResult::kError); continue; }
        if (AllZero(now)) { p.Finish(FreezeResult::kNotCompressible); continue; }
        const uint64_t sequence = map.Sequence(block) + 1;
        if (sequence != p.sequence || now != p.raw) {
            p.raw.swap(now);
            p.sequence = sequence;
            const FreezeResult again = Compress(g, options, p);
            if (again != FreezeResult::kFrozen) { p.Finish(again); continue; }
        }
        ready[count] = &p;
        entries[count] = {block, p.sequence, p.image};
        ++count;
    }
    if (count == 0) return;
    const std::span<const JournalBlock> record(entries.data(), count);
    const auto finish = [&](size_t from, size_t to, FreezeResult result) {
        for (size_t i = from; i < to; ++i) {
            if (!ready[i]->done) ready[i]->Finish(result);
        }
    };
    const auto publish = [&](size_t n) {
        for (const JournalBlock &b : record.first(n)) map.SetFrozen(b.block, static_cast<uint32_t>(b.bytes.size()), b.sequence);
    };

    if (!map.EnsureMarker()) return finish(0, count, FreezeResult::kError);   // F2: before anything frozen reaches the disk
    if (!SettleLocked(map)) return finish(0, count, FreezeResult::kError);   // thaws still waiting for the checkpointer: the journal takes one freeze record, alone
    const JournalWriteResult journaled = JournalWrite(map, Kind::kFreeze, record);   // throws only with no whole record
    // D1: from here a record may be live. Running out of memory must fail the file while the blocks' lock is still held (hence a handler in here,
    // not a function-try-block): otherwise writers are let into a block whose journal record the next start redoes over their rows. Only
    // std::bad_alloc: anything else (a crash-step test's simulated crash) passes through.
    try {
        switch (journaled) {
            case JournalWriteResult::kOk: break;
            case JournalWriteResult::kNotWritten: return finish(0, count, FreezeResult::kError);
            case JournalWriteResult::kSyncFailed: FailStop(map, first, "freeze journal sync", errno); return finish(0, count, FreezeResult::kError);
            case JournalWriteResult::kLiveRecord:
                FailStop(map, first, "freeze journal (a live record was never redone)", EEXIST);
                return finish(0, count, FreezeResult::kError);
        }
        Reached(Step::kJournalWritten);
        for (size_t k = 0; k < count; ++k) {
            const uint64_t block = entries[k].block;
            size_t image_written = 0;
            if (WriteImage(fd, g, block, entries[k].bytes, &image_written) == Applied::kOk) continue;
            if (UndoFreeze(fd, g, block, ready[k]->raw, entries[k].bytes.size(), image_written)) {
                // The blocks before k are whole and the undo's sync covers them: publish them. The blocks behind k were not touched.
                bool committed = false;
                if (k == 0) {
                    ClearOrFailStop(map, block, "freeze journal clear");
                } else {
                    committed = Commit(map, Kind::kFreeze, record.first(k));
                }
                finish(0, k, committed ? FreezeResult::kFrozen : FreezeResult::kError);
                return finish(k, k + 1, FreezeResult::kError);
            }
            const int err = errno;
            // The data may hold any mix of image and rows: published frozen, readers decode the image or see the rows absent, never read image bytes
            // as rows.
            publish(k + 1);
            FailStop(map, block, "freeze undo", err);
            return finish(0, count, FreezeResult::kError);
        }
        if (!SyncData(fd)) {
            const int err = errno;
            publish(count);
            FailStop(map, first, "freeze data sync", err);
            return finish(0, count, FreezeResult::kError);
        }
        Reached(Step::kDataSynced);
        if (!Commit(map, Kind::kFreeze, record)) return finish(0, count, FreezeResult::kError);
        finish(0, count, FreezeResult::kFrozen);
    } catch (const std::bad_alloc &) {
        // A block still listed raw that holds the image reads as absent in a failed file (RawListedBlockHoldsImage).
        FailStop(map, first, "freeze (out of memory after its journal record)", ENOMEM);
        finish(0, count, FreezeResult::kError);
    }
}

}  // namespace

void FreezeBlocks(int fd, FreezeMap &map, std::span<FreezeItem> items, const Options &options) {
    if (items.size() > XStoreTunables::FREEZE_BATCH_BLOCKS) throw std::invalid_argument("FreezeBlocks: more blocks than a batch holds");
    const Geometry &g = map.geometry();
    const bool writable = Writable(fd);
    std::vector<Prepared> batch;
    batch.reserve(items.size());
    for (FreezeItem &item : items) {
        if (item.block >= map.block_count() || !g.Freezable(item.block, map.total_rows())) {
            item.result = FreezeResult::kNotFreezable;
            continue;
        }
        if (!writable) {
            item.result = FreezeResult::kError;
            continue;
        }
        Prepared p;
        p.item = &item;
        item.result = ReadForFreeze(fd, map, p);
        if (item.result == FreezeResult::kFrozen) item.result = Compress(g, options, p);
        if (item.result != FreezeResult::kFrozen) continue;
        item.result = FreezeResult::kError;   // until it is committed
        batch.push_back(std::move(p));
    }
    if (batch.empty()) return;
    Reached(Step::kPrepared);
    while (std::any_of(batch.begin(), batch.end(), [](const Prepared &p) { return !p.done; })) CommitBatch(fd, map, batch, options);
    if (options.chooser != nullptr) {
        for (const FreezeItem &item : items) {
            if (item.result == FreezeResult::kFrozen) options.chooser->frozen_with = item.method;
        }
    }
}

FreezeResult FreezeBlock(int fd, FreezeMap &map, uint64_t block, const Options &options) {
    FreezeItem item{.block = block};
    FreezeBlocks(fd, map, {&item, 1}, options);
    return item.result;
}

bool ThawBlock(int fd, FreezeMap &map, uint64_t block) {
    const bool thawed = ThawBlocks(fd, map, {&block, 1});
    // The operator's thaw is complete when it returns: what ThawBlocks left to the checkpointer is settled here.
    if (map.PendingThaws() != 0) {
        std::lock_guard op(map.op_mutex());
        if (!map.retired() && !map.failed() && !SettleLocked(map)) return false;
    }
    return thawed;
}

// One journal record (one flush) is all a thaw waits for: the rows are written and published raw, and the record stays live until SettlePendingThaws
// (the checkpointer, a freeze, the operator's ThawBlock, or the limit THAW_PENDING_MAX_BLOCKS) syncs the data and clears the journal.
bool ThawBlocks(int fd, FreezeMap &map, std::span<const uint64_t> blocks) {
    if (blocks.size() > XStoreTunables::FREEZE_BATCH_BLOCKS) throw std::invalid_argument("ThawBlocks: more blocks than a batch holds");
    if (blocks.empty()) return true;
    const Geometry &g = map.geometry();
    if (blocks.back() >= map.block_count() || !Writable(fd)) return false;
    std::array<FileRangeLock::Run, XStoreTunables::FREEZE_BATCH_BLOCKS> runs;
    for (size_t i = 0; i < blocks.size(); ++i) runs[i] = {g.ByteOffset(blocks[i]), g.ByteLength(blocks[i])};
    // Exactly the listed blocks, all at once: taken one by one while holding others, they would deadlock against a scan's chunk lock.
    const FileRangeLockRunsGuard guard(map.data_path(), runs.data(), blocks.size());
    std::lock_guard op(map.op_mutex());
    if (map.retired() || map.failed()) return false;

    struct Held {
        std::string image, raw;
    };
    std::array<Held, XStoreTunables::FREEZE_BATCH_BLOCKS> held;
    std::array<JournalBlock, XStoreTunables::FREEZE_BATCH_BLOCKS> entries;
    size_t count = 0;
    bool all = true;
    for (const uint64_t block : blocks) {
        if (!map.IsFrozen(block)) continue;
        Held &h = held[count];
        // Damaged or unreadable: never thawed (the image is the only copy of the rows; writing anything else over it would lose them for good).
        if (ReadImage(fd, map, block, h.image) != BlockRead::kOk || DecodeImage(map, block, h.image, h.raw) != BlockRead::kOk) {
            all = false;
            continue;
        }
        entries[count] = {block, map.Sequence(block) + 1, h.raw};
        ++count;
    }
    if (count == 0) return all;
    const std::span<const JournalBlock> record(entries.data(), count);
    const uint64_t first = record.front().block;
    if (!map.EnsureMarker()) return false;   // F2 (a post-journal Save then never has to create it)
    // Too many waiting: settle them first (the journal and the record sizes in recovery stay bounded). A failure of it is a fail-stop.
    if (map.PendingThaws() + count > XStoreTunables::THAW_PENDING_MAX_BLOCKS && !SettleLocked(map)) return false;
    uint64_t journal_end = 0;
    const JournalWriteResult journaled = JournalWrite(map, Kind::kThaw, record, map.journal_end(), &journal_end);   // throws only with no whole record
    try {   // D1, as in FreezeBlock
        switch (journaled) {
            case JournalWriteResult::kOk: break;
            case JournalWriteResult::kNotWritten: return false;
            case JournalWriteResult::kSyncFailed: FailStop(map, first, "thaw journal sync", errno); return false;
            case JournalWriteResult::kLiveRecord: FailStop(map, first, "thaw journal (a live record was never redone)", EEXIST); return false;
        }
        map.AddPendingThaws(journal_end, static_cast<uint32_t>(count));
        Reached(Step::kJournalWritten);
        const auto punch = [&](size_t n) {
            for (size_t i = 0; i < n; ++i) PunchThawZeros(fd, g, record[i].block, record[i].bytes, held[i].image.size());
        };
        const auto publish = [&](size_t n) {
            for (size_t i = 0; i < n; ++i) map.SetRaw(record[i].block, record[i].sequence);
        };
        for (size_t k = 0; k < count; ++k) {
            const uint64_t block = record[k].block;
            const Applied applied = WriteThawRows(fd, g, block, record[k].bytes, held[k].image.size());
            if (applied == Applied::kOk) continue;
            if (UndoThaw(fd, g, block, held[k].image)) {
                // The blocks before k are whole and the undo's sync covers them: settle the journal (its records, this one included, are done with) and
                // publish them. The blocks behind k were not touched.
                if (!SettleLocked(map)) return false;
                punch(k);
                publish(k);
                return false;
            }
            // The map still says frozen: a block that is now partly raw decodes as damaged, its rows read absent.
            FailStop(map, block, "thaw undo", errno);
            return false;
        }
        punch(count);   // best effort, and not synced here: a hole reads as the zeros that were there
        publish(count);
        return all;
    } catch (const std::bad_alloc &) {
        FailStop(map, first, "thaw (out of memory after its journal record)", ENOMEM);
        return false;
    }
}

SettleResult SettlePendingThaws(const std::string &data_path) {
    const std::shared_ptr<FreezeMap> map = FreezeRegistry::Instance().Find(data_path);
    if (!map || map->PendingThaws() == 0) return SettleResult::kNothing;
    std::lock_guard op(map->op_mutex());
    if (map->retired() || map->failed() || map->PendingThaws() == 0) return SettleResult::kNothing;
    return SettleLocked(*map) ? SettleResult::kSettled : SettleResult::kFailed;
}

namespace {

// The body of RecoverFile, under the map's op mutex.
RecoveryResult RedoJournal(int fd, FreezeMap &map) {
    RecoveryResult result;
    std::vector<std::unique_ptr<JournalRecord>> records;
    bool torn_tail = false;
    switch (JournalRead(map, records, torn_tail)) {
        case JournalState::kEmpty: return result;
        case JournalState::kTorn:
            spdlog::warn("[FREEZE] - Discarded a torn journal record of {}: the data file was not touched", map.data_path());
            result.ok = ClearOrFailStop(map, FreezeMap::NO_BLOCK, "journal recovery clear");
            return result;
        case JournalState::kReadError:
            FailStop(map, FreezeMap::NO_BLOCK, "journal recovery read", errno);
            result.ok = false;
            return result;
        case JournalState::kTooLong:
            FailStop(map, FreezeMap::NO_BLOCK, "journal recovery (record longer than any block)", EINVAL);
            result.ok = false;
            return result;
        case JournalState::kRecord: break;
    }
    if (torn_tail) spdlog::warn("[FREEZE] - Discarded a torn journal record behind {} whole one(s) of {}: its thaw was never acknowledged", records.size(), map.data_path());
    // F1 and the records' own layout: every block of every record is checked before a byte of the data file is touched (I2: a freeze image must decode).
    // A freeze record is always alone; the records of a journal with several are thaws.
    const Geometry &g = map.geometry();
    const Kind kind = records.front()->kind;
    const bool is_freeze = kind == Kind::kFreeze;
    bool fits = !is_freeze || records.size() == 1;
    uint64_t bad_block = FreezeMap::NO_BLOCK;
    std::string scratch;
    for (const auto &record_ptr : records) {
        const JournalRecord &record = *record_ptr;
        fits = fits && record.kind == kind && record.row_length == g.row_length && record.total_rows == map.total_rows();
        for (const JournalBlock &b : record.blocks) {
            if (!fits) break;
            fits = b.block < map.block_count() && g.Freezable(b.block, map.total_rows()) &&
                   (is_freeze ? b.bytes.size() >= BLOCK_HEADER_BYTES && b.bytes.size() <= g.ByteLength(b.block) : b.bytes.size() == g.ByteLength(b.block));
            if (fits && is_freeze) {
                BlockHeader header;
                std::memcpy(&header, b.bytes.data(), sizeof header);
                scratch.resize(static_cast<size_t>(g.ByteLength(b.block)));
                fits = header.row_count == g.RowCount(b.block) &&
                       DecodeBlock(b.bytes.data(), b.bytes.size(), static_cast<uint32_t>(scratch.size()), static_cast<uint32_t>(g.RowCount(b.block)),
                                   scratch.data()) == DecodeStatus::kOk;
            }
            if (!fits && b.block < map.block_count()) bad_block = b.block;
        }
        if (!fits) break;
    }
    std::vector<JournalBlock> all;   // the blocks of every record, in order: they point into `records`, which outlive this
    for (const auto &record : records) all.insert(all.end(), record->blocks.begin(), record->blocks.end());
    if (!fits) {
        spdlog::error("[FREEZE] - The journal of {} ({} record(s), {} block(s) from block {}, layout {} x {}) does not belong to the file; it is kept",
                      map.data_path(), records.size(), all.size(), all.front().block, records.front()->row_length, records.front()->total_rows);
        FailStop(map, bad_block, "journal recovery check", EINVAL);
        result.ok = false;
        return result;
    }
    bool applied = true;
    for (const JournalBlock &b : all) {
        applied = is_freeze ? WriteImage(fd, g, b.block, b.bytes) == Applied::kOk : WriteThawRows(fd, g, b.block, b.bytes, 0) == Applied::kOk;
        if (!applied) break;
    }
    if (applied) applied = SyncData(fd);   // one sync for every block of every record (a journal of thaws can hold hundreds)
    if (applied && !is_freeze) {
        for (const JournalBlock &b : all) PunchThawZeros(fd, g, b.block, b.bytes, 0);
    }
    if (!applied) {
        const int err = errno;
        // As in the operations: never let image bytes be read as rows. A half-applied thaw is registered over the whole block (it decodes as damaged).
        for (const JournalBlock &b : all) {
            map.SetFrozen(b.block, static_cast<uint32_t>(is_freeze ? b.bytes.size() : g.ByteLength(b.block)), b.sequence);
        }
        FailStop(map, all.front().block, "journal recovery redo", err);
        result.ok = false;
        return result;
    }
    result.recovered = true;
    result.ok = Commit(map, kind, all);
    spdlog::warn("[FREEZE] - Redid an interrupted {} of {} block(s) in {} record(s) from block {} of {}", is_freeze ? "freeze" : "thaw", all.size(),
                 records.size(), all.front().block, map.data_path());
    return result;
}

}  // namespace

RecoveryResult RecoverFile(int fd, FreezeMap &map) {
    (void)walring::Checkpointer::Instance();   // as in JournalWrite
    RecoveryResult result;
    std::lock_guard op(map.op_mutex());
    if (map.retired()) {
        result.retired = true;
        return result;
    }
    if (map.failed()) {
        result.ok = false;
        return result;
    }
    try {
        return RedoJournal(fd, map);
    } catch (const std::bad_alloc &) {   // D1: a record may be on disk and was not redone (or not cleared)
        FailStop(map, FreezeMap::NO_BLOCK, "journal recovery (out of memory)", ENOMEM);
        result.ok = false;
        return result;
    }
}

// ---- readers (Task 4) ----

bool RawListedBlockHoldsImage(int fd, const FreezeMap &map, uint64_t block) {
    char first = 0;
    return ::pread(fd, &first, 1, static_cast<off_t>(map.geometry().ByteOffset(block))) == 1 && LooksFrozen(&first);
}

bool LayoutMatches(const FreezeMap &map, uint16_t row_length) {
    if (map.geometry().row_length == row_length) return true;
    spdlog::error("[FREEZE] - {} is read with rows of {} bytes but its freeze map has {}: the read is refused (a layout change over frozen blocks)",
                  map.data_path(), row_length, map.geometry().row_length);
    return false;
}

ssize_t PreadRaw(int fd, const FreezeMap &map, void *buf, size_t len, off_t offset) {
    const bool failed = map.failed();
    const Geometry &g = map.geometry();
    const uint64_t begin = static_cast<uint64_t>(offset), end = begin + len;
    if (failed && g.row_length == 0) {   // no block can be told apart (start-up found no readable .CFG): the bytes may be an image
        errno = EIO;
        return -1;
    }
    if (g.row_length == 0 || len == 0 || (!failed && !map.AnyFrozenInBytes(begin, end))) return ::pread(fd, buf, len, offset);
    const uint64_t limit = g.BlockOfRow((end - 1) / g.row_length) + 1;   // M4: no search past the request
    char *out = static_cast<char *>(buf);
    size_t done = 0;
    thread_local std::string raw;   // consumed before the next block: no callback runs in between
    while (done < len) {
        const uint64_t pos = begin + done;
        const uint64_t block = g.BlockOfRow(pos / g.row_length);
        const uint64_t block_begin = g.ByteOffset(block), block_end = block_begin + g.ByteLength(block);
        const size_t in_block = static_cast<size_t>(std::min<uint64_t>(len - done, block_end - pos));
        if (map.IsFrozen(block)) {
            // Only the rows up to the request's end are decoded; the bytes of `raw` after them are stale and never copied.
            const uint64_t needed_rows = (pos - block_begin + in_block + g.row_length - 1) / g.row_length;
            switch (ReadBlock(fd, map, block, raw, needed_rows >= g.RowCount(block) ? 0u : static_cast<uint32_t>(needed_rows))) {
                case BlockRead::kOk: std::memcpy(out + done, raw.data() + (pos - block_begin), in_block); break;
                case BlockRead::kDamaged: std::memset(out + done, 0, in_block); break;   // absent, like MaterializeRows
                case BlockRead::kFailed: return -1;                                        // errno from the read, or ENOMEM
            }
            done += in_block;
            continue;
        }
        if (failed && block < map.block_count() && RawListedBlockHoldsImage(fd, map, block)) {
            std::memset(out + done, 0, in_block);   // absent (D1)
            done += in_block;
            continue;
        }
        // A run of raw blocks up to the next frozen one (or the end of the request) is one pread; a failed file stops at the block's own end (M1:
        // the next block's first row can be past it when the zone-map block has an empty part).
        uint64_t run_end = end;
        if (failed) {
            if (block < map.block_count()) run_end = std::min(end, block_end);
        } else if (const uint64_t next = map.NextFrozenAtOrAfter(block, limit); next < map.block_count()) {
            run_end = std::min(end, g.ByteOffset(next));
        }
        const size_t want = static_cast<size_t>(run_end - pos);
        size_t got = 0;
        while (got < want) {
            const ssize_t n = ::pread(fd, out + done + got, want - got, static_cast<off_t>(pos + got));
            if (n < 0) {
                if (errno == EINTR) continue;
                return -1;
            }
            if (n == 0) return static_cast<ssize_t>(done + got);   // end of file
            got += static_cast<size_t>(n);
        }
        done += got;
    }
    return static_cast<ssize_t>(done);
}

const char *MaterializeRows(const FreezeMap &map, const char *mapped_base, uint64_t first_row, uint64_t rows, std::vector<char> &out) {
    const size_t bytes = static_cast<size_t>(rows * map.geometry().row_length);
    if (out.size() < bytes) out.resize(bytes);
    return MaterializeRowsInto(map, mapped_base, first_row, rows, out.data());
}

const char *MaterializeRowsInto(const FreezeMap &map, const char *mapped_base, uint64_t first_row, uint64_t rows, char *dst_base,
                                const CellBytes *want, bool poison_scratch) {
    const Geometry &g = map.geometry();
    const size_t row_length = g.row_length;
    const bool failed = map.failed();
    thread_local std::vector<char> block_raw;   // a block cut by the range's ends; consumed before the next block, no callback in between
    const uint64_t end_row = first_row + rows;
    const uint64_t limit = rows == 0 ? 0 : g.BlockOfRow(end_row - 1) + 1;   // M4
    uint64_t cursor = first_row;
    while (cursor < end_row) {
        const uint64_t block = g.BlockOfRow(cursor);
        const uint64_t first = g.FirstRow(block), block_stop = first + g.RowCount(block);
        char *dst = dst_base + (cursor - first_row) * row_length;
        if (map.IsFrozen(block)) {
            // At the range's ends the image lies partly outside the caller's READ lock: a freeze or thaw locks the whole block, so it is still stable.
            const uint64_t stop = std::min(block_stop, end_row);
            const size_t bytes = static_cast<size_t>((stop - cursor) * row_length);
            const uint64_t image_length = map.FrozenLength(block);
            const bool whole = cursor == first && stop == block_stop;
            if (!whole) {
                block_raw.resize(static_cast<size_t>(g.ByteLength(block)));
                if (poison_scratch) std::memset(block_raw.data(), 0xA5, block_raw.size());
            }
            char *target = whole ? dst : block_raw.data();
            // F1: the length came from disk; a bad one would read past the block.
            const bool length_ok = image_length >= BLOCK_HEADER_BYTES && image_length <= g.ByteLength(block);
            materialized_blocks.fetch_add(1, std::memory_order_relaxed);
            if (want != nullptr) partial_blocks.fetch_add(1, std::memory_order_relaxed);
            const DecodeStatus status = !length_ok ? DecodeStatus::kCorrupt
                                                   : DecodeBlock(mapped_base + g.ByteOffset(block), static_cast<size_t>(image_length),
                                                                 static_cast<uint32_t>(g.ByteLength(block)), static_cast<uint32_t>(g.RowCount(block)), target, nullptr, want,
                                                                 whole ? 0u : static_cast<uint32_t>(stop - first));   // rows past `stop` are never read
            if (status == DecodeStatus::kNoMemory) throw std::bad_alloc();   // a failure, never absent rows
            if (status != DecodeStatus::kOk) {
                ReportDamaged(map, block, !length_ok ? "image length out of bounds" : "image corrupt");
                std::memset(dst, 0, bytes);
            } else if (!whole) {
                std::memcpy(dst, block_raw.data() + (cursor - first) * row_length, bytes);
            }
            cursor = stop;
        } else if (failed && block < map.block_count() && LooksFrozen(mapped_base + g.ByteOffset(block))) {
            const uint64_t stop = std::min(block_stop, end_row);
            std::memset(dst, 0, static_cast<size_t>((stop - cursor) * row_length));   // absent (D1)
            cursor = stop;
        } else {
            // A failed file stops at the block's own end (M1, see PreadRaw).
            uint64_t stop = end_row;
            if (failed) {
                if (block < map.block_count()) stop = std::min(end_row, block_stop);
            } else if (const uint64_t next = map.NextFrozenAtOrAfter(block, limit); next < map.block_count()) {
                stop = std::min(end_row, g.FirstRow(next));
            }
            std::memcpy(dst, mapped_base + cursor * row_length, static_cast<size_t>((stop - cursor) * row_length));
            cursor = stop;
        }
    }
    return dst_base;
}

namespace detail {

bool Unlinked(int fd) {
    struct stat st {};
    return fstat(fd, &st) != 0 || st.st_nlink == 0;   // a failing fstat counts as removed: the record is dropped, never applied to a new year
}

void RefuseWrite(const FreezeMap &map, const char *why) {
    // what() reaches clients: the file's name only. The full path stays in the server's log.
    spdlog::error("[FREEZE] - A write to {} was refused: {}", map.data_path(), why);
    throw std::runtime_error("write to " + std::filesystem::path(map.data_path()).filename().string() + " refused: " + why);
}

void ThawQueue::Add(uint64_t first, uint64_t last) {
    for (uint64_t b = map.NextFrozenAtOrAfter(first, last + 1); !retired && b < map.block_count(); b = map.NextFrozenAtOrAfter(b + 1, last + 1)) {
        blocks[count++] = b;
        if (count == blocks.size()) Flush();
    }
}

void ThawQueue::Flush() {
    const std::span<const uint64_t> batch(blocks.data(), count);
    count = 0;
    if (retired || batch.empty() || ThawBlocks(fd, map, batch)) return;
    if (map.retired()) {
        retired = true;
        return;
    }
    // One attempt (D5). Name a block that stayed frozen; with none, the journal clear failed and the file is failed.
    const auto stuck = std::find_if(batch.begin(), batch.end(), [&](uint64_t b) { return map.IsFrozen(b); });
    RefuseWrite(map, ("block " + std::to_string(stuck != batch.end() ? *stuck : batch.front()) + " cannot be thawed").c_str());
}

}  // namespace detail
// ---- start-up and removal (Task 7) ----

namespace {

// Fail-stop of a year no operation is running on (start-up, removal). The map is made here when there is none; a row length or row count of 0 makes
// one with no blocks, which only refuses.
void FailYear(const std::string &data_path, uint16_t row_length, uint64_t rows, const char *what, int err) {
    // Without a row count there are no blocks to tell images apart: the map then has no row length either, and every read of the file is refused.
    const std::shared_ptr<FreezeMap> map = FreezeRegistry::Instance().GetOrCreate(data_path, rows != 0 ? row_length : 0, rows);
    std::lock_guard op(map->op_mutex());
    FailStop(*map, FreezeMap::NO_BLOCK, what, err);
}

// True also when it cannot be told.
bool HasJournal(const std::string &data_path) {
    struct stat st {};
    if (stat(JournalPath(data_path).c_str(), &st) != 0) return errno != ENOENT;
    return st.st_size != 0;
}

// One year of OpenDatabaseDir whose data file is open and holds `rows` > 0 rows of a known length.
void OpenYear(int fd, const std::string &data_path, uint16_t row_length, uint64_t rows, bool marker) {
    const std::shared_ptr<FreezeMap> map = FreezeRegistry::Instance().GetOrCreate(data_path, row_length, rows);
    {
        std::lock_guard op(map->op_mutex());
        const bool had_frz = FreezeMap::FrzExists(data_path);
        // A damaged .frz, or a missing one in a database that has ever frozen a block, is rebuilt from the blocks (their first byte is the truth).
        if (!map->Load() || (marker && !had_frz)) {
            if (!map->RebuildFromBlocks(fd)) {
                FailStop(*map, FreezeMap::NO_BLOCK, "start-up freeze map rebuild", errno);   // an all-raw map would pass images for rows
                return;
            }
            bool dir_sync_failed = false;
            if (!map->Save(&dir_sync_failed)) {
                if (dir_sync_failed) {
                    FailStop(*map, FreezeMap::NO_BLOCK, "start-up freeze map save", errno);
                    return;
                }
                spdlog::warn("[FREEZE] - Could not save the rebuilt freeze map of {}; the next start rebuilds it again", data_path);
            }
        }
    }
    (void)RecoverFile(fd, *map);   // a failure leaves the map failed and in the registry
}

}  // namespace

std::optional<unsigned short> YearOfStem(std::string_view stem) {
    unsigned short year = 0;
    const auto [end, ec] = std::from_chars(stem.data(), stem.data() + stem.size(), year);
    if (ec != std::errc{} || end != stem.data() + stem.size() || (stem.size() > 1 && stem.front() == '0')) return std::nullopt;
    return year;
}

size_t OpenDatabaseDir(const std::string &db_dir, uint16_t row_length, const std::function<std::string(unsigned short year)> &year_path,
                       bool config_missing) {
    bool marker = false;
    std::set<unsigned short> years, data_years;
    std::error_code ec;
    for (std::filesystem::directory_iterator it(db_dir, ec), end; !ec && it != end; it.increment(ec)) {
        const std::string name = it->path().filename().string();
        if (name == "frozen.marker") marker = true;
        const size_t dot = name.find('.');
        if (dot == std::string::npos) continue;
        const std::optional<unsigned short> year = YearOfStem(std::string_view(name).substr(0, dot));
        if (!year) continue;
        const std::string_view suffix = std::string_view(name).substr(dot);
        if (suffix == ".frz" || suffix == ".fjr" || suffix == ".frz.tmp") years.insert(*year);
        else if (suffix == ".XSTORE") data_years.insert(*year);
    }
    if (ec) {
        // A filesystem's lost+found that this process may not even search holds no file it could read or write: nothing to protect. Any other
        // directory stops start-up: its permissions may be repaired, and its frozen blocks must be known then.
        if (std::filesystem::path(db_dir).filename() == "lost+found" && access(db_dir.c_str(), X_OK) != 0 && errno == EACCES) {
            spdlog::warn("[FREEZE] - No access to {}; skipped", db_dir);
            return 0;
        }
        throw std::runtime_error("cannot list " + db_dir + " to recover its frozen blocks: " + ec.message());
    }
    if (marker) years.insert(data_years.begin(), data_years.end());

    size_t opened = 0;
    for (const unsigned short year : years) {
        const std::string data_path = year_path(year);
        const int fd = open(data_path.c_str(), O_RDWR | O_CLOEXEC);
        if (fd < 0) {
            const int err = errno;
            // Only a name that is not there at all makes the freeze files orphans (a link that leads nowhere, to a disk not mounted, is a year file):
            // they are deleted before an insert can create the year again.
            struct stat name {};
            if (err == ENOENT && lstat(data_path.c_str(), &name) != 0 && errno == ENOENT) {
                spdlog::warn("[FREEZE] - {} has freeze files but no data file; deleting them", data_path);
                (void)RemoveYearFreezeFiles(data_path);   // a failure fail-stops the path
            } else {
                FailYear(data_path, row_length, 0, "start-up open of the data file", err);
            }
            continue;
        }
        const struct Closer {
            int fd;
            ~Closer() { close(fd); }
        } closer{fd};
        struct stat st {};
        const bool sized = fstat(fd, &st) == 0;
        const uint64_t rows = sized && row_length != 0 ? static_cast<uint64_t>(st.st_size) / row_length : 0;
        // Running out of memory or a filesystem error while loading or rebuilding is a redo failure like any other (never terminates). Nothing else is
        // caught: an injected crash propagates (D1).
        const auto failed = [&](const char *why, int err) {
            spdlog::error("[FREEZE] - Start-up recovery of {} failed: {}", data_path, why);
            FailYear(data_path, row_length, rows, "start-up recovery", err);   // the whole file's blocks: images in it read as absent
        };
        try {
            if (row_length == 0) {
                if (!config_missing || HasJournal(data_path)) {
                    FailYear(data_path, 0, 0, "start-up recovery without a readable .CFG (no row length)", EINVAL);
                }
            } else if (!sized) {
                FailYear(data_path, row_length, 0, "start-up size of the data file", errno);
            } else if (rows == 0) {
                if (HasJournal(data_path) || FreezeMap::FrzExists(data_path)) {
                    FailYear(data_path, row_length, 0, "start-up recovery of a data file shorter than one row", EINVAL);
                }
            } else {
                OpenYear(fd, data_path, row_length, rows, marker);
                ++opened;
            }
        } catch (const std::bad_alloc &e) {
            failed(e.what(), ENOMEM);
        } catch (const std::filesystem::filesystem_error &e) {
            failed(e.what(), e.code().value());
        }
    }
    return opened;
}

bool RemoveYearFreezeFiles(const std::string &data_path) {
    bool removed = false;
    int err = JournalClear(data_path) ? 0 : errno;
    const std::string frz = FreezeMap::FrzPath(data_path);
    const std::pair<std::string, FaultPoint> files[] = {
        {JournalPath(data_path), FaultPoint::kJournalRemove}, {frz, FaultPoint::kFrzRemove}, {frz + ".tmp", FaultPoint::kFrzRemove}};
    for (const auto &[path, point] : files) {
        if (Fail(point)) err = EIO;
        else if (unlink(path.c_str()) == 0) removed = true;
        else if (errno != ENOENT) err = errno;
    }
    // Never retried (the sticky rule of XStore_WalCheckpoint.h).
    if (removed && !walring::FsyncDirectory(std::filesystem::path(data_path).parent_path().string())) err = errno;
    if (err == 0) return true;
    FailYear(data_path, 0, 0, "removal of the freeze files of a removed year", err);
    FreezeRegistry::Instance().DropPrefix(data_path, /*keep_frozen=*/true);   // kept: a repeated removal does not lift the refusal
    return false;
}


}  // namespace xstore::frozen

namespace walring {

bool SettleThawsOf(const std::string &data_path) {
    return xstore::frozen::SettlePendingThaws(data_path) != xstore::frozen::SettleResult::kFailed;
}

void AppendPendingThawPaths(std::vector<std::string> &out) { xstore::frozen::FreezeRegistry::Instance().PendingThawPaths(out); }

}  // namespace walring
