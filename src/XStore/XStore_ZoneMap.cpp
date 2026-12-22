#include "include/XStore/XStore_ZoneMap.h"
#include "include/XStore/XStore_PendingMap.h"
#include "include/Logger/Logger.h"
#include <algorithm>
#include <cstring>
#include <filesystem>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/uio.h>
#include <unistd.h>

int CreateIndexReplacement(const std::string &path, const void *header, size_t header_bytes) {
    // Every allocation before the first file operation: nothing after the rename may throw.
    const std::string tmp = path + ".new";
    std::string dir = std::filesystem::path(path).parent_path().string();
    if (dir.empty()) dir = ".";
    const int fd = open(tmp.c_str(), O_RDWR | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        spdlog::error("[INDEX] - Cannot create {} ({}); keeping the old index", tmp, strerror(errno));
        return -1;
    }
    const auto fail = [&](const char *step) {
        spdlog::error("[INDEX] - Cannot {} {} ({}); keeping the old index", step, tmp, strerror(errno));
        close(fd);
        unlink(tmp.c_str());
        return -1;
    };
    if (pwrite(fd, header, header_bytes, 0) != static_cast<ssize_t>(header_bytes)) return fail("write the header of");
    if (fdatasync(fd) != 0) return fail("sync");
    if (rename(tmp.c_str(), path.c_str()) != 0) return fail("rename");
    const int dir_fd = open(dir.c_str(), O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (dir_fd < 0 || fsync(dir_fd) != 0) {
        spdlog::warn("[INDEX] - Cannot sync directory {} after replacing {} ({}); a crash leaves either index, both "
                     "dirty, and the next start rebuilds it", dir, path, strerror(errno));
    }
    if (dir_fd >= 0) close(dir_fd);
    return fd;
}

bool ZoneMapFile::Open(const std::string &path, uint16_t row_length, uint32_t tracked_column_count) {
    path_ = path;
    fd_ = open(path.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd_ < 0) return false;

    struct stat st{};
    if (fstat(fd_, &st) == 0 && st.st_size >= static_cast<off_t>(sizeof(ZoneMapFileHeader))) {
        ssize_t read_bytes = pread(fd_, &header_, sizeof(header_), 0);
        if (read_bytes != static_cast<ssize_t>(sizeof(header_)) || header_.magic != ZoneMapFileHeader{}.magic) {
            return false; // corrupt/foreign file -- caller falls back to no acceleration
        }
        dirty_on_disk_ = header_.dirty != 0;
        // A block size this row length does not give (a stale header the startup check did not see: no .XSTORE, or
        // corrupt) is as unusable as an old version: its blocks would be read and folded at the wrong rows.
        if (header_.version != ZONE_MAP_VERSION || tracked_column_count > header_.tracked_column_count ||
            header_.rows_per_block != RowsPerBlock(row_length)) {
            // A zone map is always a derived, rebuildable index, never a
            // source of truth (TryGetBlockStats already treats "no
            // coverage" as a valid answer, not an error) -- discarding
            // old-format bytes is always safe: the only effect is losing
            // pushdown acceleration for this file until XStore::InitDB's
            // startup rebuild (see Task 5) repopulates it from raw data.
            // Truncating and rewriting a fresh header is simpler and just
            // as safe as trying to migrate old 40-byte entries into the
            // new 48-byte layout in place.
            //
            // The tracked_column_count > header_.tracked_column_count arm
            // is the Task 6 fix: RebuildOneYearZoneMap (Task 5) passes the
            // real, possibly-grown per-DB EffectiveTrackedColumnCount, but
            // an existing file already at the current ZONE_MAP_VERSION used
            // to short-circuit past this whole branch, silently keeping its
            // old (narrower) on-disk tracked_column_count forever -- so
            // ZoneMapNeedsRebuild's mismatch check would never converge,
            // and every InitDB() would re-scan and re-fold the same rows
            // into a too-narrow header without ever tracking the newly-wide
            // columns. Strictly-greater (never `!=`) matters: it guarantees
            // this can only ever widen, never shrink -- an insert-path
            // caller that (today) still passes the global default has no
            // way to accidentally truncate away a file some earlier rebuild
            // already widened.
            if (ftruncate(fd_, 0) != 0) {
                spdlog::error("[ZONE MAP] - Failed to truncate stale {}", path);
                return false;
            }
            // The discarded file may have described rows that are still in the data file: mark the empty one dirty
            // so a start that finds it (e.g. after a crash before InitDB's rebuild) rebuilds it instead of trusting
            // it. A rebuild never comes here (it truncates the file to 0 bytes before opening it).
            if (!WriteFreshHeader(row_length, tracked_column_count)) return false;
            MarkDirtyOnDisk();
            return true;
        }
    } else {
        // Too short for a header: new, or left by a crash between a rebuild's truncate and its header write. The two
        // look the same, so the fresh header goes out dirty, in ONE pwrite and with NO fdatasync (Open runs under the
        // global registry mutex). Crash-safe unsynced: the dirty header either reached disk (dirty => rebuild) or did
        // not (still too short => rebuild); it can never read clean. dirty_on_disk_ stays false, so the first write's
        // EnsureDirtyOnDisk makes it durable under this file's mutex, and MarkClean still cleans an unwritten file.
        if (!WriteFreshHeader(row_length, tracked_column_count)) return false;
    }
    return true;
}

bool ZoneMapFile::WriteFreshHeader(uint16_t row_length, uint32_t tracked_column_count) {
    header_ = ZoneMapFileHeader{};
    dirty_on_disk_ = false;
    header_.dirty = 1; // never written clean: see Open
    header_.tracked_column_count = tracked_column_count;
    header_.rows_per_block = RowsPerBlock(row_length);
    ssize_t written = pwrite(fd_, &header_, sizeof(header_), 0);
    if (written != static_cast<ssize_t>(sizeof(header_))) {
        spdlog::error("[ZONE MAP] - Failed to write header to zone map file");
        return false;
    }
    return true;
}

off_t ZoneMapFile::BlockFileOffset(uint64_t block_index) const {
    return static_cast<off_t>(sizeof(ZoneMapFileHeader)) +
           static_cast<off_t>(block_index) * header_.tracked_column_count * sizeof(ZoneMapEntry);
}

ZoneMapFile::CachedBlock &ZoneMapFile::EnsureBlockLoaded(uint64_t block_index) {
    auto found = cache_.find(block_index);
    if (found != cache_.end()) return found->second;

    CachedBlock block;
    block.entries.assign(header_.tracked_column_count, ZoneMapEntry{});
    block.fold_end_known = true; // never-touched block: nothing folded

    off_t offset = BlockFileOffset(block_index);
    const size_t block_bytes = header_.tracked_column_count * sizeof(ZoneMapEntry);
    struct stat st{};
    if (fstat(fd_, &st) != 0) {
        block.fold_end_known = false;
    } else if (st.st_size >= offset + static_cast<off_t>(block_bytes)) {
        // Existing on-disk block -- load its current (always-durable) stats.
        if (pread(fd_, block.entries.data(), block_bytes, offset) != static_cast<ssize_t>(block_bytes)) {
            block.fold_end_known = false;
        } else if (!block.entries.empty()) {
            const ZoneMapEntry &e0 = block.entries[0];
            if (ZoneMapNullCount(e0) != 0) {
                block.fold_end_known = false;
            } else if (e0.valid_count != 0) {
                block.fold_end = e0.last_row_index + 1;
            }
        }
    }
    // Otherwise: never-touched block, zero-initialized entries above are correct.

    lru_order_.push_back(block_index);
    CachedBlock &ref = cache_.emplace(block_index, std::move(block)).first->second;
    cached_bytes_ += block_bytes;
    xstore::SidecarCacheAdd(block_bytes);
    EvictIfOverCapacity(); // never evicts block_index: it is the newest in lru_order_
    return ref;
}

void ZoneMapFile::EvictIfOverCapacity() {
    while (xstore::SidecarCacheOver(cache_.size())) {
        const uint64_t victim = lru_order_.front();
        const auto it = cache_.find(victim);
        // A block that cannot be written stays cached and dirty (its stats exist nowhere else); the next eviction
        // attempt, MarkClean, FinishRebuild and the destructor retry it.
        if (it->second.dirty && !WriteBlock(victim, it->second)) return;
        const size_t bytes = it->second.entries.size() * sizeof(ZoneMapEntry);
        lru_order_.erase(lru_order_.begin());
        cache_.erase(it);
        cached_bytes_ -= bytes;
        xstore::SidecarCacheSub(bytes);
    }
}

void ZoneMapFile::DropCache() {
    cache_.clear();
    lru_order_.clear();
    xstore::SidecarCacheSub(cached_bytes_);
    cached_bytes_ = 0;
}

bool ZoneMapFile::FlushAllDirty() {
    std::vector<uint64_t> blocks;
    for (const auto &[index, block] : cache_) {
        if (block.dirty) blocks.push_back(index);
    }
    std::sort(blocks.begin(), blocks.end()); // the writes run in file order
    bool all_written = true;
    for (uint64_t b : blocks) all_written &= WriteBlock(b, cache_.at(b));
    return all_written;
}

bool ZoneMapFile::FlushDirtyForTests() {
    std::lock_guard lock(mutex_);
    bool ok = FlushAllDirty();
    if (old_ != nullptr) ok &= old_->FlushDirtyForTests();
    return ok;
}

uint64_t ZoneMapFile::BlockWritesForTests() const {
    std::lock_guard lock(mutex_);
    return block_writes_;
}

void ZoneMapFile::UpdateRow(uint64_t row_index, const std::vector<ZoneMapObservation> &observations, uint32_t pad_to) {
    std::lock_guard lock(mutex_);
    // Not rebuilding: this one compare. A keep-old rebuild updates the old index first (it gets every writer call). A
    // running rebuild folds this row later, from the data file, unless a parallel group already folded it.
    if (frontier_ != kNoRebuild) [[unlikely]] {
        if (old_ != nullptr) old_->UpdateRow(row_index, observations, pad_to);
        if (row_index >= frontier_ && fold_.FoldedEnd(row_index) <= row_index) return;
    }
    UpdateRowLocked(row_index, observations, pad_to, /*write_through=*/false);
}

void ZoneMapFile::RebuildFoldRow(uint64_t row_index, const std::vector<ZoneMapObservation> &observations, uint32_t pad_to) {
    std::lock_guard lock(mutex_);
    if (frontier_ == kNoRebuild || row_index < frontier_) return; // not rebuilding, or already folded
    UpdateRowLocked(row_index, observations, pad_to, /*write_through=*/true); // the builder is told of a failed write
}

void ZoneMapFile::UpdateRowLocked(uint64_t row_index, const std::vector<ZoneMapObservation> &observations, uint32_t pad_to, bool write_through) {
    EnsureDirtyOnDisk(); // covers the block pwrite, now or at the flush
    uint64_t block_index = BlockIndexForRow(row_index, header_.rows_per_block);
    CachedBlock &block = EnsureBlockLoaded(block_index);
    TouchLru(block_index);
    const ZoneMapObservation *obs = observations.data();
    FoldRowIntoBlock(block, row_index, observations.size(), pad_to, [obs](size_t i) { return obs[i]; });
    // Write-behind: the block is ahead of the file until it leaves the cache, MarkClean, FinishRebuild or the destructor
    // writes it. The index is dirty on disk (EnsureDirtyOnDisk above), so a crash before that is rebuilt at the next
    // start. UpdateRow's signature is fire-and-forget (no failure-reaction path): a failed write is logged inside
    // WriteBlock and the block stays dirty and cached, to be retried.
    block.dirty = true;
    if (write_through) static_cast<void>(WriteBlock(block_index, block));
}

void ZoneMapFile::UpdateRows(const ZoneMapFoldView &view) {
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild) [[unlikely]] { // same rules as UpdateRow, row by row
        if (old_ != nullptr) old_->UpdateRows(view);
        static_cast<void>(FoldBatchLocked(view, [this](uint64_t row) { return row < frontier_ || fold_.FoldedEnd(row) > row; }, false));
        return;
    }
    static_cast<void>(FoldBatchLocked(view, [](uint64_t) { return true; }, false)); // written later, see UpdateRowLocked
}

bool ZoneMapFile::RebuildFoldRows(const ZoneMapFoldBatch &batch) {
    std::lock_guard lock(mutex_);
    if (frontier_ == kNoRebuild) return true;
    return FoldBatchLocked(batch.View(), [this](uint64_t row) { return row >= frontier_; }, true); // below F: already folded
}

template <class Keep>
bool ZoneMapFile::FoldBatchLocked(const ZoneMapFoldView &view, Keep keep, bool write_through) {
    bool all_written = true;
    CachedBlock *block = nullptr;
    uint64_t block_index = 0;
    size_t obs_begin = 0;
    for (size_t i = 0; i < view.rows; obs_begin = view.obs_end[i], ++i) {
        const uint64_t row_index = view.row_index[i];
        if (!keep(row_index)) continue;
        const uint64_t b = BlockIndexForRow(row_index, header_.rows_per_block);
        if (block == nullptr || b != block_index) {
            // A block leaving the cache is written first (EvictIfOverCapacity), so a reload (cache eviction, out-of-order
            // rows) reads what was folded.
            EnsureDirtyOnDisk();
            block = &EnsureBlockLoaded(b);
            block->dirty = true;
            TouchLru(b);
            block_index = b;
        }
        const size_t count = view.obs_end[i] - obs_begin;
        if (view.values == nullptr) {
            const ZoneMapObservation *obs = view.observations + obs_begin;
            FoldRowIntoBlock(*block, row_index, count, view.pad_to, [obs](size_t j) { return obs[j]; });
            continue;
        }
        const double *values = view.values + obs_begin;
        const uint8_t *numeric = view.numeric->data() + view.numeric_base + obs_begin;
        FoldRowIntoBlock(*block, row_index, count, view.pad_to,
                         [values, numeric](size_t j) { return ZoneMapObservation{static_cast<uint32_t>(j), values[j], numeric[j] != 0}; });
    }
    if (write_through) all_written &= FlushAllDirty();
    return all_written;
}

void ZoneMapFile::TouchLru(uint64_t block_index) {
    if (lru_order_.back() == block_index) return; // the common case, a stream working in one block, moves nothing
    lru_order_.erase(std::remove(lru_order_.begin(), lru_order_.end(), block_index), lru_order_.end());
    lru_order_.push_back(block_index);
}

// Kept out of line, as it was before the getter: inlined into UpdateRows the fold cost ~25 % more CPU (Mystic perf, 2026-10-29).
template <class Get>
__attribute__((noinline)) void ZoneMapFile::FoldRowIntoBlock(CachedBlock &block, uint64_t row_index, size_t count, uint32_t pad_to, Get get) {
    std::vector<ZoneMapEntry> &entries = block.entries;
    if (count > 0 || (pad_to > 0 && header_.tracked_column_count > 0)) {
        block.fold_end = std::max(block.fold_end, row_index + 1);
    }
    for (size_t i = 0; i < count; ++i) {
        const ZoneMapObservation obs = get(i);
        if (obs.column_idx >= header_.tracked_column_count) continue; // beyond cap -- not tracked, always safe
        ZoneMapEntry &e = entries[obs.column_idx];
        if (obs.is_numeric) {
            e.min_value = (e.valid_count == 0) ? obs.value : std::min(e.min_value, obs.value);
            e.max_value = (e.valid_count == 0) ? obs.value : std::max(e.max_value, obs.value);
            e.sum_value += obs.value;
            e.sum_sq_value += obs.value * obs.value;
            // Compared against the on-disk row_index, not first-observed-wins
            // -- a backfilled (out-of-order) insert must still correctly
            // displace an already-recorded first/last if it's chronologically
            // more extreme, the same way min/max above compare against the
            // running value rather than trusting insertion order.
            if (e.valid_count == 0 || row_index < e.first_row_index) {
                e.first_value = obs.value;
                e.first_row_index = row_index;
            }
            if (e.valid_count == 0 || row_index > e.last_row_index) {
                e.last_value = obs.value;
                e.last_row_index = row_index;
            }
            e.valid_count++;
        } else {
            e.null_count++;
        }
    }

    // Columns beyond the last observation (row narrower than this file's
    // tracked width -- Task 2: observations only cover present columns now)
    // are holes exactly like an explicitly-unset present column above, so
    // they still bump null_count -- clamped to this file's own tracked width,
    // never writing past entries' bounds.
    const uint32_t pad_end = std::min(pad_to, header_.tracked_column_count);
    for (uint32_t col = static_cast<uint32_t>(count); col < pad_end; ++col) {
        entries[col].null_count++;
    }
}

bool ZoneMapFile::WriteBlock(uint64_t block_index, CachedBlock &block) {
    const std::vector<ZoneMapEntry> &entries = block.entries;
    ssize_t written = pwrite(fd_, entries.data(), entries.size() * sizeof(ZoneMapEntry), BlockFileOffset(block_index));
    if (written == static_cast<ssize_t>(entries.size() * sizeof(ZoneMapEntry))) {
        block.dirty = false;
        ++block_writes_;
        return true;
    }
    // Short/failed write -- the in-memory cache_ entry is now AHEAD of
    // what's actually on disk for this block (it stays dirty, and the callers
    // keep it cached and do not call the index clean): a later reopen of a
    // file that was called clean must never read a stale baseline as
    // trustworthy. Logged, matching how XStore_Wal.cpp treats an
    // equivalent short/failed durability write it can't propagate
    // synchronously; RebuildFoldRows reports it to the builder.
    spdlog::error("[ZONE MAP] - Short/failed write to block {}", block_index);
    return false;
}

bool ZoneMapFile::NeedsOverwriteCheck(uint64_t first_row, uint64_t row_count) {
    if (row_count == 0) return false;
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild) [[unlikely]] return NeedsOverwriteCheckRebuildingLocked(first_row, row_count);
    if (header_.tracked_column_count == 0) return false; // nothing is ever folded
    return BlocksNeedOverwriteCheck(first_row, first_row + row_count - 1);
}

bool ZoneMapFile::NeedsOverwriteCheckRebuildingLocked(uint64_t first_row, uint64_t row_count) {
    // The old index of a keep-old rebuild must learn of the overwrite too: true if either file needs the check.
    if (old_ != nullptr && old_->NeedsOverwriteCheck(first_row, row_count)) return true;
    if (header_.tracked_column_count == 0) return false;
    if (first_row + row_count > frontier_) {
        if (fold_.Active()) {
            bool needs = false;
            ForEachWriterRun(first_row, first_row + row_count - 1,
                             [&](uint64_t first, uint64_t last) { needs = needs || BlocksNeedOverwriteCheck(first, last); });
            return needs;
        }
        if (first_row >= frontier_) return false; // a running rebuild has not folded these rows
        row_count = frontier_ - first_row;
    }
    return BlocksNeedOverwriteCheck(first_row, first_row + row_count - 1);
}

bool ZoneMapFile::BlocksNeedOverwriteCheck(uint64_t first_row, uint64_t last_row) {
    const uint64_t rpb = header_.rows_per_block;
    for (uint64_t b = BlockIndexForRow(first_row, rpb); b <= BlockIndexForRow(last_row, rpb); ++b) {
        const CachedBlock &block = EnsureBlockLoaded(b);
        if (ZoneMapEntryInexact(block.entries[0])) continue;
        if (!block.fold_end_known || std::max(first_row, b * rpb) < block.fold_end) return true;
    }
    return false;
}

template <class Fn>
void ZoneMapFile::ForEachWriterRun(uint64_t first_row, uint64_t last_row, Fn &&fn) const {
    uint64_t row = first_row;
    while (row <= last_row) {
        const uint64_t end = row < frontier_ ? frontier_ : fold_.FoldedEnd(row);
        if (end > row) {
            const uint64_t run_last = std::min(last_row, end - 1);
            fn(row, run_last);
            row = run_last + 1;
        } else {
            if (!fold_.Active() || row >= fold_.TotalRows()) return;
            row = fold_.NextGroupBegin(row);
        }
    }
}

void ZoneMapFile::MarkInexact(uint64_t first_row, uint64_t last_row) {
    std::lock_guard lock(mutex_);
    if (old_ != nullptr) old_->MarkInexact(first_row, last_row);
    MarkInexactLocked(first_row, last_row);
}

void ZoneMapFile::MarkInexactLocked(uint64_t first_row, uint64_t last_row) {
    if (header_.tracked_column_count == 0) return;
    if (last_row >= frontier_) {
        if (fold_.Active()) {
            ForEachWriterRun(first_row, last_row, [this](uint64_t first, uint64_t last) { MarkInexactRunLocked(first, last); });
            return;
        }
        if (first_row >= frontier_) return; // a running rebuild has not folded these rows
        last_row = frontier_ - 1;
    }
    MarkInexactRunLocked(first_row, last_row);
}

void ZoneMapFile::MarkInexactRunLocked(uint64_t first_row, uint64_t last_row) {
    const uint64_t rpb = header_.rows_per_block;
    const size_t block_bytes = header_.tracked_column_count * sizeof(ZoneMapEntry);
    // Blocks past the end of the file that no insert has changed were never written, so nothing is folded there: this
    // bounds a huge range to the blocks that exist. A block changed but not yet written (write-behind) exists too.
    struct stat st{};
    if (fstat(fd_, &st) != 0) {
        spdlog::error("[ZONE MAP] - fstat failed while marking blocks inexact");
        return;
    }
    uint64_t blocks_on_disk = 0;
    if (st.st_size > BlockFileOffset(0)) blocks_on_disk = static_cast<uint64_t>(st.st_size - BlockFileOffset(0)) / block_bytes;
    for (const auto &[index, cached] : cache_) {
        if (cached.dirty) blocks_on_disk = std::max(blocks_on_disk, index + 1);
    }
    if (blocks_on_disk == 0) return;
    const uint64_t last_block = BlockIndexForRow(last_row, rpb);
    for (uint64_t b = BlockIndexForRow(first_row, rpb); b <= last_block && b < blocks_on_disk; ++b) {
        CachedBlock &block = EnsureBlockLoaded(b);
        std::vector<ZoneMapEntry> &entries = block.entries;
        if (ZoneMapEntryInexact(entries[0])) continue;
        if (entries[0].valid_count == 0 && ZoneMapNullCount(entries[0]) == 0) continue; // nothing folded
        EnsureDirtyOnDisk();
        for (ZoneMapEntry &e : entries) e.null_count |= ZONE_MAP_INEXACT_BIT;
        ++mark_writes_;
        if (pwrite(fd_, entries.data(), block_bytes, BlockFileOffset(b)) != static_cast<ssize_t>(block_bytes)) {
            spdlog::error("[ZONE MAP] - Short/failed write marking block {} inexact", b);
        } else {
            block.dirty = false; // the write carried the whole block, whatever was still unwritten in it
        }
    }
}

bool ZoneMapFile::DeleteRows(uint64_t first_row, uint64_t last_row, const std::function<bool()> &punch_data) {
    std::lock_guard lock(mutex_);
    // The data punch, run exactly once: through the old index of a keep-old rebuild, which flags and resets its own
    // blocks around it (it runs once on every path of DeleteRows). This file's own steps keep their order around it.
    const auto punch = [&] { return old_ != nullptr ? old_->DeleteRows(first_row, last_row, punch_data) : punch_data(); };
    if (header_.tracked_column_count == 0) return punch();
    EnsureDirtyOnDisk(); // before the data punch: a crash after it must find the index dirty
    const uint64_t rpb = header_.rows_per_block;
    // Fully covered blocks: [full_begin, full_end). Empty when the range sits inside one block.
    const uint64_t full_begin = (first_row + rpb - 1) / rpb;
    uint64_t full_end = (last_row + 1) / rpb;
    // A running rebuild owns every block not yet complete: never reset one (the builder may have folded part of it, or
    // be about to). Such a block falls to the partial-end path below, which flags only what lies under F (or in a
    // folded group prefix). Fully folded blocks of the first such run are reset like blocks below F.
    if (full_end * rpb > frontier_) {
        const uint64_t first = full_begin * rpb;
        const uint64_t owned_end = first < frontier_ ? frontier_ : fold_.FoldedEnd(first);
        full_end = std::max(full_begin, std::min(full_end, owned_end / rpb));
    }
    if (full_begin >= full_end) {
        MarkInexactLocked(first_row, last_row);
        return punch();
    }
    if (first_row < full_begin * rpb) MarkInexactLocked(first_row, full_begin * rpb - 1);
    if (last_row >= full_end * rpb) MarkInexactLocked(full_end * rpb, last_row);
    if (!punch()) {
        MarkInexactLocked(full_begin * rpb, full_end * rpb - 1); // the rows may be partly gone
        return false;
    }
    const off_t begin = BlockFileOffset(full_begin);
    if (fallocate64(fd_, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, begin, BlockFileOffset(full_end) - begin) != 0) {
        spdlog::error("[ZONE MAP] - Cannot reset blocks {}..{} after a range delete ({}); flagging them instead",
                      full_begin, full_end - 1, strerror(errno));
        MarkInexactLocked(full_begin * rpb, full_end * rpb - 1);
        return true;
    }
    ++mark_writes_;
    for (auto &[b, block] : cache_) {
        if (b < full_begin || b >= full_end) continue;
        std::fill(block.entries.begin(), block.entries.end(), ZoneMapEntry{});
        block.fold_end = 0;
        block.fold_end_known = true;
        block.dirty = false; // the file range is a hole now (or was never written): zeros on both sides
    }
    return true;
}

uint64_t ZoneMapFile::MarkWritesForTests() const {
    std::lock_guard lock(mutex_);
    return mark_writes_;
}

bool ZoneMapFile::BlockInexact(uint64_t block_index) {
    if (pending_ && pending_->IsPending(block_index)) return true;   // its entries miss the rows not folded yet
    const auto entry = TryGetBlockEntry(block_index, 0);
    return entry.has_value() && ZoneMapEntryInexact(*entry);
}

std::optional<std::vector<ZoneMapEntry>> ZoneMapFile::TryGetBlockStats(uint64_t block_index) {
    if (pending_ && pending_->IsPending(block_index)) return std::nullopt;   // outstanding index update: scan
    std::shared_lock lock(mutex_);
    if ((block_index + 1) * header_.rows_per_block > frontier_) { // not rebuilt yet
        if (old_ == nullptr) return std::nullopt;
        served_from_old_.fetch_add(1, std::memory_order_relaxed);
        return old_->TryGetBlockStats(block_index); // the old width: callers check column < size()
    }
    auto cached = cache_.find(block_index);
    if (cached != cache_.end()) return cached->second.entries; // the cached copy is the current one (a dirty block is ahead of the file)

    off_t offset = BlockFileOffset(block_index);
    struct stat st{};
    if (fstat(fd_, &st) != 0) return std::nullopt; // real I/O failure
    if (st.st_size < offset + static_cast<off_t>(header_.tracked_column_count * sizeof(ZoneMapEntry))) {
        // Never-touched block -- a real, safe zero'd answer, not an error.
        return std::vector<ZoneMapEntry>(header_.tracked_column_count, ZoneMapEntry{});
    }
    std::vector<ZoneMapEntry> entries(header_.tracked_column_count);
    ssize_t read_bytes = pread(fd_, entries.data(), header_.tracked_column_count * sizeof(ZoneMapEntry), offset);
    if (read_bytes != static_cast<ssize_t>(header_.tracked_column_count * sizeof(ZoneMapEntry))) return std::nullopt;
    return entries;
}

std::optional<ZoneMapEntry> ZoneMapFile::TryGetBlockEntry(uint64_t block_index, uint32_t column) {
    if (pending_ && pending_->IsPending(block_index)) return std::nullopt;   // outstanding index update: scan
    std::shared_lock lock(mutex_);
    if ((block_index + 1) * header_.rows_per_block > frontier_) { // not rebuilt yet
        if (old_ == nullptr) return std::nullopt;
        served_from_old_.fetch_add(1, std::memory_order_relaxed);
        return old_->TryGetBlockEntry(block_index, column); // at the old width
    }
    if (column >= header_.tracked_column_count) return std::nullopt;
    const auto cached = cache_.find(block_index);
    if (cached != cache_.end()) return cached->second.entries[column];
    ZoneMapEntry entry{};
    const ssize_t read_bytes = pread(fd_, &entry, sizeof(entry), BlockFileOffset(block_index) + static_cast<off_t>(column * sizeof(entry)));
    // 0 bytes: past the end of the file, a never-touched block -- the zeroed entry is the true answer.
    if (read_bytes != 0 && read_bytes != static_cast<ssize_t>(sizeof(entry))) return std::nullopt;
    return entry;
}

void ZoneMapFile::PrefetchBlockEntries(uint64_t first_block, uint64_t end_block, uint32_t column) {
    std::shared_lock lock(mutex_);
    if (column >= header_.tracked_column_count) return;
    end_block = std::min(end_block, frontier_ / header_.rows_per_block);   // blocks a running rebuild has not reached are read from the old file
    if (first_block >= end_block) return;
    // The farthest entry cached means the range was read lately: skip the hint, which costs a syscall that 64 concurrent
    // queries on a warm file would pay for nothing (measured +6 % warm with a hint per block).
    ZoneMapEntry probe;
    const iovec target{&probe, sizeof(probe)};
    if (preadv2(fd_, &target, 1, BlockFileOffset(end_block - 1) + static_cast<off_t>(column * sizeof(ZoneMapEntry)), RWF_NOWAIT) == static_cast<ssize_t>(sizeof(probe))) return;
    // One hint over the whole range: sequential disk reads rather than one page-sized read per block. A hint only: a failure
    // means the later reads wait for the disk themselves.
    (void)posix_fadvise(fd_, BlockFileOffset(first_block), BlockFileOffset(end_block) - BlockFileOffset(first_block), POSIX_FADV_WILLNEED);
}

void ZoneMapFile::MarkDirtyOnDisk() {
    header_.dirty = 1;
    if (pwrite(fd_, &header_, sizeof(header_), 0) == static_cast<ssize_t>(sizeof(header_)) && fdatasync(fd_) == 0) {
        dirty_on_disk_ = true;
        ++dirty_mark_writes_;
        return;
    }
    // Log-and-continue: inserts must not fail; the next write retries (dirty_on_disk_ stays false). header_.dirty
    // stays 1 in memory: a failed pwrite/fdatasync may still have put the 1 on disk, and any later header write
    // must not turn that into a 0 over index content that was not marked.
    spdlog::error("[ZONE MAP] - Failed to persist dirty flag");
}

void ZoneMapFile::MarkDirty() {
    std::lock_guard lock(mutex_);
    EnsureDirtyOnDisk();
}

bool ZoneMapFile::MarkClean() {
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild) return false; // half-built: must stay dirty
    if (!FlushAllDirty()) return false;        // a block still only in memory: the index is not complete on disk
    if (fdatasync(fd_) != 0) return false;
    if (!dirty_on_disk_ && header_.dirty == 0) return true; // dirty=1 may be on disk unsynced (new file, failed mark)
    header_.dirty = 0;
    if (pwrite(fd_, &header_, sizeof(header_), 0) != static_cast<ssize_t>(sizeof(header_)) || fdatasync(fd_) != 0) {
        header_.dirty = 1;
        return false;
    }
    dirty_on_disk_ = false;
    return true;
}

bool ZoneMapFile::BeginRebuild(uint32_t new_tracked_column_count) {
    std::lock_guard lock(mutex_);
    return BeginRebuildLocked(new_tracked_column_count);
}

BeginRebuildResult ZoneMapFile::BeginLiveRebuild(uint32_t new_tracked_column_count) {
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild) return BeginRebuildResult::kAlreadyRebuilding; // another builder owns it: touch nothing
    return BeginKeepOldLocked(new_tracked_column_count) ? BeginRebuildResult::kStarted : BeginRebuildResult::kFailed;
}

void ZoneMapFile::AdoptOpenState(ZoneMapFile &from) noexcept {
    fd_ = from.fd_;
    header_ = from.header_;
    dirty_on_disk_ = from.dirty_on_disk_;
    cache_ = std::move(from.cache_);        // its dirty blocks go with the file they belong to
    lru_order_ = std::move(from.lru_order_);
    cached_bytes_ = from.cached_bytes_;     // the process-wide count is unchanged: the bytes only changed owner
    from.cached_bytes_ = 0;
    // path_ stays empty: the name now belongs to the new file (the old one is unlinked and never begins a rebuild).
}

bool ZoneMapFile::BeginKeepOldLocked(uint32_t new_tracked_column_count) {
    // The old index is dirty on disk before anything else (a crash from here on rebuilds whichever file the name ends
    // up on), and stays so: its writes never sync again.
    EnsureDirtyOnDisk();
    if (!dirty_on_disk_ || path_.empty()) {
        spdlog::error("[ZONE MAP] - Cannot mark the index dirty before a rebuild; keeping it as it is");
        return false;
    }
    ZoneMapFileHeader fresh = header_; // rows_per_block kept
    fresh.magic = ZoneMapFileHeader{}.magic;
    fresh.version = ZONE_MAP_VERSION;
    fresh.tracked_column_count = new_tracked_column_count;
    fresh.dirty = 1;
    // Allocated before the rename: from the rename to the end of this function nothing may throw (AdoptOpenState only
    // moves; the clears and stores are noexcept), so the object can never be left half switched.
    auto old = std::make_unique<ZoneMapFile>();
    const int new_fd = CreateIndexReplacement(path_, &fresh, sizeof(fresh));
    if (new_fd < 0) return false;
    old->AdoptOpenState(*this);
    old_ = std::move(old);
    fd_ = new_fd;
    // Field by field: rows_per_block is unchanged and must not be written (RowsPerBlockValue reads it unlocked).
    header_.magic = fresh.magic;
    header_.version = fresh.version;
    header_.tracked_column_count = fresh.tracked_column_count;
    header_.dirty = 1;
    dirty_on_disk_ = true;
    ++dirty_mark_writes_;
    DropCache(); // keep-old: the blocks went to old_ (AdoptOpenState); in place: the file was just truncated
    frontier_ = 0;
    fold_.Reset(0, 0);
    old_width_.store(old_->header_.tracked_column_count, std::memory_order_release);
    rebuilding_.store(true, std::memory_order_release);
    return true;
}

bool ZoneMapFile::BeginRebuildLocked(uint32_t new_tracked_column_count) {
    // Owner rule: the index is dirty on disk before it is truncated. A failure here changes nothing.
    EnsureDirtyOnDisk();
    if (!dirty_on_disk_) {
        spdlog::error("[ZONE MAP] - Cannot mark the index dirty before a rebuild; keeping it as it is");
        return false;
    }
    if (ftruncate(fd_, 0) != 0) {
        spdlog::error("[ZONE MAP] - Cannot truncate the index for a rebuild ({}); keeping it as it is", strerror(errno));
        return false;
    }
    // From here the old content is gone, so the rebuild state is entered whatever happens. rows_per_block is kept (it
    // derives from the row length, which never changes) and is not written to: RowsPerBlockValue reads it unlocked.
    header_.magic = ZoneMapFileHeader{}.magic;
    header_.version = ZONE_MAP_VERSION;
    header_.tracked_column_count = new_tracked_column_count;
    header_.dirty = 1;
    dirty_on_disk_ = false;
    if (pwrite(fd_, &header_, sizeof(header_), 0) == static_cast<ssize_t>(sizeof(header_)) && fdatasync(fd_) == 0) {
        dirty_on_disk_ = true;
        ++dirty_mark_writes_;
    } else {
        // The file may now be too short for a header: a start reads that as "rebuild". Every write retries the header
        // through EnsureDirtyOnDisk, and FinishRebuild refuses to end the rebuild until it is durable.
        spdlog::error("[ZONE MAP] - Failed to write the fresh header of a rebuild");
    }
    DropCache(); // keep-old: the blocks went to old_ (AdoptOpenState); in place: the file was just truncated
    frontier_ = 0;
    fold_.Reset(0, 0);
    rebuilding_.store(true, std::memory_order_release);
    return true;
}

void ZoneMapFile::EnterUntrustedRebuildState() {
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild) return;
    frontier_ = 0;
    rebuilding_.store(true, std::memory_order_release);
}

void ZoneMapFile::AdvanceFrontier(uint64_t new_frontier) {
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild && new_frontier > frontier_) frontier_ = new_frontier;
}

void ZoneMapFile::SetLiveFoldGroups(uint64_t group_rows, uint64_t total_rows) {
    std::lock_guard lock(mutex_);
    if (frontier_ != kNoRebuild) fold_.Reset(group_rows, total_rows);
}

uint64_t ZoneMapFile::MarkFolded(uint64_t begin, uint64_t end) {
    std::lock_guard lock(mutex_);
    if (frontier_ == kNoRebuild || !fold_.Active()) return frontier_;
    const uint64_t watermark = fold_.MarkFolded(begin, end);
    if (watermark > frontier_) frontier_ = watermark;
    return frontier_;
}

bool ZoneMapFile::FinishRebuild() {
    std::lock_guard lock(mutex_);
    if (frontier_ == kNoRebuild) return true;
    EnsureDirtyOnDisk();
    if (!dirty_on_disk_) {
        spdlog::error("[ZONE MAP] - The rebuilt index has no durable header yet; it stays in rebuild");
        return false;
    }
    if (!FlushAllDirty()) {
        spdlog::error("[ZONE MAP] - The rebuilt index has blocks that could not be written yet; it stays in rebuild");
        return false;
    }
    frontier_ = kNoRebuild;
    fold_.Reset(0, 0);
    old_width_.store(0, std::memory_order_release);
    if (old_ != nullptr) { // unlinked: nothing to write its unwritten blocks to
        std::lock_guard lock_old(old_->mutex_);
        old_->DropCache();
    }
    old_.reset(); // closes the old (unlinked) file
    rebuilding_.store(false, std::memory_order_release);
    return true;
}

uint64_t ZoneMapFile::DirtyMarkWritesForTests() const {
    std::lock_guard lock(mutex_);
    return dirty_mark_writes_;
}

ZoneMapFile::~ZoneMapFile() {
    if (fd_ >= 0) {
        try {
            if (!FlushAllDirty()) spdlog::error("[ZONE MAP] - Closing with stats blocks that could not be written; the next start rebuilds");
        } catch (...) { // a destructor must not throw; the dirty flag is on disk, so a start rebuilds the index
        }
        close(fd_);
    }
    xstore::SidecarCacheSub(cached_bytes_);
}
