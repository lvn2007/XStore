#include "include/XStore/XStore_Internal.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_WalRing.h"
#include "include/DataStructs/TimeStruct.h"
#include "include/DataStructs/FileRangeLock.h"
#include <spdlog/fmt/fmt.h>
#include "include/Logger/Logger.h"
#include <cstring>
#include <filesystem>
#include <optional>
#include <fcntl.h>
#include <unistd.h>
#include <vector>

// UNARY INSERT
void XStore::UnaryInsert(unsigned long long int unix_time, const XStore_Proto::RowData &data, std::string_view db_name_view,
                          XStore_Proto::UnaryInsert_REP *return_data, XStore_Proto::WalDurabilityMode durability_mode) {
    if (RejectInsertIfShutDown(return_data->mutable_insertstatus(), "UNARY INSERT")) return;
    // Ensure dbName string is all capitalized
    const std::string &db_name = UpperCaseInto(db_name_view);

    // Base directory of a DB
    const std::string &db_base_path_str = CachedDbBasePath(db_name);

    // Fetch cfgStruct from cache, loading from disk on first use. This also
    // covers "DB does not exist": GetOrLoadCfg stats the .CFG file itself on
    // a cache miss, so a separate upfront is_directory() check on every call
    // (cache hit or not) would just be a redundant stat -- dropped.
    // The cfg epoch is loaded BEFORE the cfg is read (see WalRecord::cfg_epoch).
    const uint32_t cfg_epoch = CfgEpoch();
    XStore_Proto::ConfigStruct cfg_struct;
    std::shared_ptr<const xstore::layout::RowLayout> layout;
    if (!GetOrLoadCfg(db_name, db_base_path_str, cfg_struct, &layout)) {
        std::string err_msg = fmt::format("[UNARY INSERT] [DB: {}] - DB does not exist", db_name);
        SetTaggedStatus(return_data->mutable_insertstatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return;
    }

    // A row that cannot fit even before any string bytes is rejected up front, as the old size check did (before the index
    // width is grown for it). Everything else (wrong kind, narrow overflow, a long string) is found by the packer below.
    if (!layout->CanFit(static_cast<size_t>(data.fielddata_size()))) {
        std::string err_msg = fmt::format("[UNARY INSERT] [DB: {}] - Row of {} columns exceeds configured row length {}", db_name,
                                          data.fielddata_size(), cfg_struct.rowlength());
        SetTaggedStatus(return_data->mutable_insertstatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return;
    }

    // Hand off to the WAL instead of writing the data file directly here --
    // EnqueueWalRecord's shard writer thread fsyncs (for SYNC) and applies
    // this exact row before returning control (ASYNC returns immediately
    // after the lock-free enqueue). A WalRecord represents one write
    // REQUEST (1..N rows, one completion future per request) --
    // UnaryInsert's request is always exactly 1 row; BatchInsert/
    // RangeInsert build the same type with N rows per year-bucket group
    // instead of needing a separate WAL path.
    WalRecord record;
    record.db_name = db_name;
    record.db_base_path = db_base_path_str;
    record.layout = layout;
    record.time_resolution = cfg_struct.timeresolution();
    record.row_length = cfg_struct.rowlength();
    record.cfg_epoch = cfg_epoch;
    record.durability_mode = durability_mode;
    // Built here (not after the enqueue) so the year can route the record; the success message below reuses it.
    const TimeStruct curr_ts(unix_time, cfg_struct.timeresolution());
    record.year = curr_ts.year;
    // A year a removal left blocked is refused here: an ASYNC row would be acknowledged, fail at apply and be trimmed from the ring.
    if (xstore::frozen::FreezeRegistry::AnyKept() && xstore::frozen::YearBlocked(CachedYearFilePath(db_base_path_str, curr_ts.year))) [[unlikely]] {
        std::string err_msg = fmt::format("[UNARY INSERT] [DB: {}] - {}.XSTORE is {}", db_name, curr_ts.year, kYearBlockedText);
        SetTaggedStatus(return_data->mutable_insertstatus(), "[ERROR] ", err_msg);
        spdlog::error(err_msg);
        return;
    }
    // Grow the index width to this row's width BEFORE any WalRecord/zone-map
    // file is created for it, so a fresh DB's first insert is born at its
    // true width instead of staying at the floor until a restart picks up
    // the grown column count (see BatchInsert/RangeInsert for the same
    // fix's multi-row form).
    const int widest = data.fielddata_size();
    MaybeGrowColumnCount(db_name, db_base_path_str, widest);
    // The width ApplyWalRecord opens/creates the zone map at and folds this
    // row at -- see WalRecord::tracked_column_count.
    // Folded in with the pre-grown `widest` so a brand-new index file is
    // created at this row's true width on this very first write, not just
    // EffectiveTrackedColumnCount's pre-growth floor.
    record.tracked_column_count = std::max(EffectiveTrackedColumnCount(cfg_struct),
                                            std::min<uint32_t>(static_cast<uint32_t>(widest), XStoreTunables::MAX_TRACKED_COLUMN_COUNT));
    // Packed straight into the record's zero-filled slot: no scratch buffer, no copy.
    // One row = a run of 1: below any threshold >= 2, so the request thread indexes, as the base build does; with threshold
    // 1 (tests) the pool is wanted. Production: !Active() || mode != ASYNC || MinRunRows() > 1 (HandOffToPool states it).
    const xstore::Indexer &indexer = xstore::Indexer::Instance();
    record.has_obs = !indexer.Active() || !HandOffToPool(1, 1, indexer.MinRunRows(), durability_mode, indexer.HandOffSync());
    xstore::layout::PackResult packed;
    if (record.has_obs) {
        record.zone_map_pad_to = record.tracked_column_count;
        record.ReserveRowsWithObs(1, static_cast<size_t>(widest));
        packed = record.AppendRowWithObs(unix_time, data);
    } else {
        record.ReserveRows(1);
        packed = record.AppendRow(unix_time, data);
    }
    if (!packed.Ok()) {
        std::string err_msg = fmt::format("[UNARY INSERT] [DB: {}] - Row rejected: {} (row length {})", db_name,
                                          xstore::layout::DescribePackResult(packed), cfg_struct.rowlength());
        SetTaggedStatus(return_data->mutable_insertstatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return;
    }

    if (durability_mode == XStore_Proto::BYPASS) {
        // Skip WAL entirely -- no queue, no CRC32, no second write. Applies
        // the row straight to the data file on THIS (ZMQ worker) thread,
        // reusing the exact same helper the WAL writer thread calls for
        // every other mode's apply step (GetOrOpenFile fd cache +
        // FileRangeLockGuard + pwrite) -- no WAL record is ever written for
        // this row, so a crash before the OS's own writeback flushes it is
        // unrecoverable (see the BYPASS comment in XStore.proto: durability
        // window is kernel writeback timing, not a fast WAL fdatasync).
        if (!ApplyWalRecord(record)) {
            std::string err_msg = fmt::format("[UNARY INSERT] [DB: {}] - BYPASS write failed", db_name);
            SetTaggedStatus(return_data->mutable_insertstatus(), "[ERROR] ", err_msg);
            spdlog::error(err_msg);
            return;
        }
    } else if (bool overloaded = false; !EnqueueWalRecord(std::move(record), &overloaded)) {
        std::string err_msg = fmt::format("[UNARY INSERT] [DB: {}] - Failed to enqueue WAL record", db_name);
        if (overloaded) err_msg += std::string("; ") + kWalOverloadedText;
        SetTaggedStatus(return_data->mutable_insertstatus(), "[ERROR] ", err_msg);
        spdlog::error(err_msg);
        return;
    }

    std::string success_msg = fmt::format("[UNARY INSERT] [DB: {}] - Inserted {} to {}.XSTORE", db_name, unix_time, curr_ts.year);
    SetTaggedStatus(return_data->mutable_insertstatus(), "[INFO] ", success_msg);
}

// UNARY QUERY
void XStore::UnaryQuery(unsigned long long int unix_time, std::string_view db_name_view, XStore_Proto::UnaryQuery_REP *return_data) {
    return_data->set_timestamp(unix_time);

    // Ensure dbName string is all capitalized
    const std::string &db_name = UpperCaseInto(db_name_view);

    // Base directory of a DB
    const std::string &db_base_path_str = CachedDbBasePath(db_name);

    // Fetch cfgStruct from cache, loading from disk on first use. This also
    // covers "DB does not exist": GetOrLoadCfg stats the .CFG file itself on
    // a cache miss, so a separate upfront is_directory() check on every call
    // (cache hit or not) would just be a redundant stat -- dropped.
    XStore_Proto::ConfigStruct cfg_struct;
    std::shared_ptr<const xstore::layout::RowLayout> layout;
    if (!GetOrLoadCfg(db_name, db_base_path_str, cfg_struct, &layout)) {
        std::string err_msg = fmt::format("[UNARY QUERY] [DB: {}] - DB does not exist", db_name);
        SetTaggedStatus(return_data->mutable_querystatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return;
    }

    //  Time structure contains all components per UNIXTIME:
    //      Year, month, day, hour, minute, sec, ...
    TimeStruct curr_ts(unix_time, cfg_struct.timeresolution());

    // Base directory of a DB & Target path of file to READ
    const std::string &target_file_path = CachedYearFilePath(db_base_path_str, curr_ts.year);

    // IF target year file DOES NOT exist -- checked explicitly because
    // GetOrOpenFile below opens with O_CREAT and would otherwise silently
    // create an empty file for a query that should just report no data.
    // IsFdCached short-circuits the stat() syscall on a warm cache: only
    // files actually opened via GetOrOpenFile are ever cached, and both
    // removal paths drop the cache entry in the same call that deletes the
    // file, so a cache hit is already proof the file exists.
    if (!IsFdCached(target_file_path) && std::filesystem::exists(target_file_path) == 0) {
        std::string err_msg = fmt::format("[UNARY QUERY] [DB: {}] - DB does not exist", db_name);
        SetTaggedStatus(return_data->mutable_querystatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return;
    }

    // Cached fd for this (dbName, year) file -- same fd cache UnaryInsert
    // uses (see GetOrOpenFile). Reads go through pread() rather than a
    // PROT_READ mmap: a RAND query's offset almost never lands on an
    // already-faulted page in a multi-GB sparse file, so mmap access paid a
    // synchronous major page fault on nearly every call -- the same
    // "major page faulting is too expensive" cost UnaryInsert's pwrite()
    // switch already fixed on the write side, just never carried over here.
    // Held for the rest of this function's scope (through the pread()
    // below) so a concurrent eviction on another thread can't close this
    // fd out from under us -- see FdShard's comment in XStore.h.
    std::shared_ptr<int> fd_handle = GetOrOpenFile(target_file_path, cfg_struct.rowlength(), curr_ts.last_epoch - curr_ts.first_epoch);
    if (!fd_handle) {
        std::string err_msg = fmt::format("[UNARY QUERY] [DB: {}] - Unable to open {}.XSTORE", db_name, curr_ts.year);
        SetTaggedStatus(return_data->mutable_querystatus(), "[ERROR] ", err_msg);
        spdlog::error(err_msg);
        return;
    }
    int fd = *fd_handle;

    //  Computes diff & offset
    unsigned long long int diff = unix_time - curr_ts.first_epoch;
    unsigned long long int offset = diff * cfg_struct.rowlength();

    // Thread-local scratch buffer, grown once and reused across calls --
    // same reasoning as UnaryInsert's RowBuf.
    thread_local std::vector<char> row_buf;
    if (row_buf.size() < static_cast<size_t>(cfg_struct.rowlength())) {
        row_buf.resize(cfg_struct.rowlength());
    }

    {
        //  Lock range prior to reading
        FileRangeLockGuard guard(target_file_path, offset, cfg_struct.rowlength(), FileRangeLock::LockType::READ);
        // A short read (or an error) must not leave the previous call's row, possibly another DB's, in the scratch buffer: the
        // unread bytes are zero, i.e. a hole.
        // Frozen-aware (cold-block compression): the map is looked up here, under the row's READ lock.
        const ssize_t pread_ret = xstore::frozen::Pread(target_file_path, fd, row_buf.data(), cfg_struct.rowlength(), static_cast<off_t>(offset));
        const size_t got = pread_ret > 0 ? static_cast<size_t>(pread_ret) : 0;
        if (got < static_cast<size_t>(cfg_struct.rowlength())) std::memset(row_buf.data() + got, 0, static_cast<size_t>(cfg_struct.rowlength()) - got);
        if (pread_ret < 0) {
            // An I/O error, or a frozen block that could not be decoded (no memory): the row is unknown, not absent.
            const std::string err_msg = fmt::format("[UNARY QUERY] [DB: {}] - Unable to read {}.XSTORE: {}", db_name, curr_ts.year, strerror(errno));
            SetTaggedStatus(return_data->mutable_querystatus(), "[ERROR] ", err_msg);
            spdlog::error(err_msg);
            return;
        }
    }

    layout->DecodeToRowData(row_buf.data(), return_data->mutable_data());
}

// UNARY DELETE
XStore_Proto::UnaryDelete_REP XStore::UnaryDelete(unsigned long long int epoch_time, std::string_view db_name_view) {
    // Protobuf obj to be returned
    XStore_Proto::UnaryDelete_REP to_return;

    // Ensure dbName string is all capitalized
    const std::string &db_name = UpperCaseInto(db_name_view);

    // Base directory of a DB
    const std::string &db_base_path_str = CachedDbBasePath(db_name);

    // Fetch cfgStruct from cache, loading from disk on first use. This also
    // covers "DB does not exist": GetOrLoadCfg stats the .CFG file itself on
    // a cache miss, so a separate upfront is_directory() check on every call
    // (cache hit or not) would just be a redundant stat -- dropped, same fix
    // already applied to UnaryInsert/UnaryQuery.
    // The cfg epoch is loaded BEFORE the cfg is read, as for the inserts (see WalRecord::cfg_epoch): the row's offset
    // comes from this cfg's row length, so the delete must not run in a DB re-created under the name since.
    const uint32_t cfg_epoch = CfgEpoch();
    XStore_Proto::ConfigStruct cfg_struct;
    if (!GetOrLoadCfg(db_name, db_base_path_str, cfg_struct)) {
        std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - DB does not exist", db_name);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return to_return;
    }

    // Time structure contains all components per UNIXTIME:
    //  Year, month, day, hour, minute, sec, ...
    TimeStruct curr_ts(epoch_time, cfg_struct.timeresolution());

    const std::string &target_file_path = CachedYearFilePath(db_base_path_str, curr_ts.year);

    // IF target file does NOT exist
    if (std::filesystem::exists(target_file_path) == 0) {
        std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - {}.XSTORE does not exist", db_name, curr_ts.year);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return to_return;
    }

    // The DB was removed (and maybe re-created with another row length) since the cfg read. Checked twice, as in
    // ApplyWalRecord: here, so a delete already stale does not open (or size) the re-created DB's year file; again
    // under the row lock below, the binding check.
    const auto removed_meanwhile = [&]() {
        std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - The DB was removed while the request ran", db_name);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
        spdlog::error(err_msg);
        return to_return;
    };
    if (!CfgEpochCurrent(db_name, cfg_epoch)) return removed_meanwhile();

    // Cached fd instead of a fresh fopen()/fclose() per call -- fallocate64()
    // just needs a plain fd (punching holes isn't an mmap operation), and
    // GetOrOpenFile already hands one back with no FILE*/fileno() layer
    // needed, same fd cache UnaryInsert/UnaryQuery use. Existence was
    // already confirmed above, so O_CREAT/ftruncate here are no-ops. Held
    // through the fallocate64() call below so a concurrent eviction on
    // another thread can't close this fd mid-delete -- see FdShard's
    // comment in XStore.h.
    std::shared_ptr<int> fd_handle = GetOrOpenFile(target_file_path, cfg_struct.rowlength(), curr_ts.last_epoch - curr_ts.first_epoch);
    if (!fd_handle) {
        std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - Unable to open {}.XSTORE", db_name, curr_ts.year);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
        spdlog::error(err_msg);
        return to_return;
    }
    int fd = *fd_handle;

    //  Computes diff & offset
    unsigned long long int diff = epoch_time - curr_ts.first_epoch;
    unsigned long long int offset = diff * cfg_struct.rowlength();

    {
        // Lock prior to file OP. Cold-block compression: a punch inside a frozen block would destroy its image, so the block is thawed first and
        // the lock kept only once it is raw (XStore_FrozenFile.h, "writers").
        std::optional<FileRangeLockGuard> guard;
        try {
            if (!xstore::frozen::LockThawedRows(
                    target_file_path, fd, &offset, 1, static_cast<uint16_t>(cfg_struct.rowlength()),
                    [&] { guard.emplace(target_file_path, offset, cfg_struct.rowlength(), FileRangeLock::LockType::WRITE); }, [&] { guard.reset(); },
                    [&] { return !CfgEpochCurrent(db_name, cfg_epoch); })) {
                return removed_meanwhile();
            }
        } catch (const std::exception &e) {
            std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - Unable to delete {} in {}.XSTORE ({})", db_name, epoch_time, curr_ts.year, e.what());
            SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
            spdlog::error(err_msg);
            return to_return;
        }

        // The binding check: after the open and the lock, before the zone map or any byte is touched. An open of the
        // re-created DB's file comes after that removal's epoch bump, so it is seen here; an fd opened before the bump
        // is one the removal waits for, and if that wait timed out while this delete waited for its lock, the bump is
        // seen here too. Per request: three acquire loads of one cache line (CfgEpoch, pre-open, here), no lock.
        if (!CfgEpochCurrent(db_name, cfg_epoch)) return removed_meanwhile();

        // The zone map still counts this row: flag its block before the row goes.
        const ZoneMapFile::Pin zmap = OpenZoneMapForDelete(db_base_path_str, curr_ts.year, cfg_struct);
        if (zmap.get() == nullptr) {
            std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - Unable to delete {} in {}.XSTORE (zone map could not be opened)",
                                              db_name, epoch_time, curr_ts.year);
            SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
            spdlog::error(err_msg);
            return to_return;
        }
        zmap->MarkInexact(diff, diff);

        // Deallocate data according to N bytes from rowLength
        if (fallocate64(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, cfg_struct.rowlength()) == 0) {
            // The punch is a metadata change fdatasync must cover: mark the file so the next checkpoint cycle
            // (and the final one at a clean stop) syncs it. No ring record carries it.
            walring::Dirty().Note(nullptr, target_file_path, offset, offset + cfg_struct.rowlength(), 0);
        } else {
            const int punch_errno = errno;
            std::string err_msg = fmt::format("[UNARY DELETE] [DB: {}] - Unable to delete {} in {}.XSTORE (fallocate failed: {})",
                                              db_name, epoch_time, curr_ts.year, strerror(punch_errno));
            SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
            spdlog::error(err_msg);
            return to_return;
        }
    }

    std::string success_msg = fmt::format("[UNARY DELETE] [DB: {}] - Deleted {} in {}.XSTORE", db_name, epoch_time, curr_ts.year);
    SetTaggedStatus(to_return.mutable_deletestatus(), "[INFO] ", success_msg);
    return to_return;
}
