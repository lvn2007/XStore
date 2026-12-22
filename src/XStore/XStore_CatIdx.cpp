#include "XStore/XStore_CatIdx.h"
#include "include/XStore/XStore.h"
#include "include/XStore/XStore_Indexer.h"
#include "include/XStore/XStore_RowScan.h"
#include "include/XStore/XStore_PendingMap.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/DataStructs/FileRangeLock.h"

#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstring>
#include <ctime>
#include <filesystem>
#include <stdexcept>
#include <thread>
#include <unordered_set>

#include <spdlog/spdlog.h>
#include <spdlog/fmt/fmt.h>

#include "include/DataStructs/TimeStruct.h"

namespace {
void BloomSetBits(unsigned char *entry, const CatIdxBloomValue &value) {
    for (const uint16_t bit : value.Bits()) {
        assert(bit < kCatIdxBloomBits);
        entry[bit >> 3] |= static_cast<unsigned char>(1u << (bit & 7u));
    }
}
bool BloomCheckBits(const unsigned char *entry, const CatIdxBloomValue &value) {
    for (const uint16_t bit : value.Bits()) {
        if ((entry[bit >> 3] & static_cast<unsigned char>(1u << (bit & 7u))) == 0) return false;
    }
    return true;
}
} // namespace

bool CatIdxFile::Open(const std::string &path, uint16_t row_length, uint32_t tracked_column_count) {
    rows_per_block_ = RowsPerBlock(row_length);
    path_ = path;

    fd_ = open(path.c_str(), O_RDWR | O_CREAT, 0644);
    if (fd_ < 0) {
        spdlog::error("[CATIDX] - Unable to open/create {}", path);
        return false;
    }

    struct stat st{};
    if (fstat(fd_, &st) != 0) return false;

    if (st.st_size >= static_cast<off_t>(sizeof(CatIdxFileHeader))) {
        CatIdxFileHeader on_disk{};
        if (pread(fd_, &on_disk, sizeof(on_disk), 0) == static_cast<ssize_t>(sizeof(on_disk)) &&
            on_disk.magic == CatIdxFileHeader{}.magic &&
            on_disk.version == XStoreTunables::CATIDX_VERSION &&
            on_disk.tracked_column_count > 0) {
            header_ = on_disk;
            width_.store(header_.tracked_column_count, std::memory_order_release);
            dirty_on_disk_ = header_.dirty != 0;
            return true;
        }
    }

    // No valid header: new, stale, or left by a crash between a rebuild's truncate and its header write. The fresh
    // header goes out dirty in ONE pwrite with NO fdatasync (Open runs under the global registry mutex): it either
    // reached disk (dirty => rebuild) or did not (too short / invalid => rebuild), so a crashed truncate can never read
    // clean. dirty_on_disk_ stays false: the first write's EnsureDirtyOnDisk syncs it under this file's mutex.
    return WriteFreshHeader(row_length, tracked_column_count);
}

bool CatIdxFile::WriteFreshHeader(uint16_t /*row_length*/, uint32_t tracked_column_count) {
    header_ = CatIdxFileHeader{};
    dirty_on_disk_ = false;
    header_.dirty = 1;
    header_.tracked_column_count = tracked_column_count;
    width_.store(header_.tracked_column_count, std::memory_order_release);
    header_.block_count = 0;
    header_.bitmap_section_offset = 0;

    if (ftruncate(fd_, static_cast<off_t>(sizeof(CatIdxFileHeader))) != 0) return false;
    ssize_t written = pwrite(fd_, &header_, sizeof(header_), 0);
    return written == static_cast<ssize_t>(sizeof(header_));
}

off_t CatIdxFile::BloomSectionFileOffset(uint64_t block_index) const {
    return static_cast<off_t>(sizeof(CatIdxFileHeader)) +
           static_cast<off_t>(block_index * header_.tracked_column_count * sizeof(BloomEntry));
}

void CatIdxFile::EnsureBlockLoaded(uint64_t block_index) {
    if (cache_.count(block_index) > 0) {
        if (lru_order_.back() != block_index) { // the common case, a stream working in one block, moves nothing
            lru_order_.erase(std::remove(lru_order_.begin(), lru_order_.end(), block_index), lru_order_.end());
            lru_order_.push_back(block_index);
        }
        return;
    }

    std::vector<BloomEntry> entries(header_.tracked_column_count);
    off_t offset = BloomSectionFileOffset(block_index);
    size_t bytes_to_read = header_.tracked_column_count * sizeof(BloomEntry);

    // Existence test is header_.block_count, NOT a raw file-size comparison
    // -- st.st_size includes whatever the appended bitmap section directory
    // added past the bloom region, and BloomSectionFileOffset's pure
    // arithmetic can land inside that directory range for a block that was
    // never actually written. header_.block_count is durably maintained
    // only by FlushBlock (real bloom writes), so it's independent of the
    // bitmap section's size.
    if (block_index < header_.block_count) {
        // Existing on-disk block -- load its current (always-durable) bloom bytes.
        [[maybe_unused]] ssize_t read_bytes = pread(fd_, entries.data(), bytes_to_read, offset);
    } else {
        // Never-touched block -- zero-initialize PURELY IN MEMORY. No disk
        // write here: this branch is reached from MightContain (a pure
        // read/query) just as often as from UpdateRow (a real mutation), and
        // a FindByValue query over sparsely-populated data must never
        // durably grow the .catidx file as a side effect of reading (see
        // ZoneMapFile's equivalent method, which has the same "read never
        // writes" contract). The durable write + block_count/header bump for
        // a genuinely never-touched block now happens in FlushBlock, which
        // is only ever called from UpdateRow.
        for (auto &e : entries) e.fill(0);
    }

    cache_[block_index] = std::move(entries);
    lru_order_.push_back(block_index);
    cached_bytes_ += bytes_to_read;
    xstore::SidecarCacheAdd(bytes_to_read);
    EvictIfOverCapacity();
}

void CatIdxFile::EvictIfOverCapacity() {
    while (xstore::SidecarCacheOver(cache_.size()) && !lru_order_.empty()) {
        const uint64_t victim = lru_order_.front();
        // A block that cannot be written stays cached and dirty (its bloom bits exist nowhere else); the next eviction
        // attempt, MarkClean, FinishRebuild and the destructor retry it.
        if (dirty_.count(victim) != 0 && !FlushBlock(victim)) return;
        lru_order_.erase(lru_order_.begin());
        cache_.erase(victim);
        const size_t bytes = header_.tracked_column_count * sizeof(BloomEntry);
        cached_bytes_ -= bytes;
        xstore::SidecarCacheSub(bytes);
    }
}

void CatIdxFile::DropCache() {
    cache_.clear();
    lru_order_.clear();
    dirty_.clear();
    xstore::SidecarCacheSub(cached_bytes_);
    cached_bytes_ = 0;
}

void CatIdxFile::MarkBlockDirty(uint64_t block_index) {
    ++write_count_;
    EnsureDirtyOnDisk(); // covers the invalidation, bloom-block and block_count header writes of the flush
    // The bitmap directory is a BITMAP BUILD-TIME SNAPSHOT of real row data, so
    // ANY bloom change to an already-bitmapped file means the underlying rows
    // changed since that snapshot was taken and the directory can no longer be
    // trusted -- it would report backfilled matches as absent (false negative)
    // and overwritten/deleted rows as still matching (false positive).
    // Invalidate on any change, not just one that would physically overlap the
    // directory bytes: an overlap-only check never trips for a write into a
    // block index that already existed at bitmap build time, since
    // bitmap_section_offset sits past every such block, which is exactly the
    // common backfill/overwrite case. Done when the block is changed in memory,
    // not when it is written: a query asks HasBitmapSection / LookupExact long
    // before the block leaves the cache. Self-heals as before -- the next bitmap
    // build pass sees HasBitmapSection() == false (its own idempotency check)
    // and rebuilds the directory from scratch over the now-current row data;
    // until then queries correctly fall back to bloom+real-scan. UpdateRow on
    // an already-bitmapped cold year is rare (bitmap build only ever targets
    // closed years), so the extra header rewrite is not a hot-path cost.
    if (header_.bitmap_section_offset != 0) {
        spdlog::warn("[CATIDX] - Block {} changed in an already-bitmapped file -- invalidating "
                     "the bitmap section; next bitmap build pass will rebuild it", block_index);
        header_.bitmap_section_offset = 0;
        [[maybe_unused]] ssize_t invalidate_written = pwrite(fd_, &header_, sizeof(header_), 0);
        fdatasync(fd_);
        // The header no longer admits the section: give its bytes back (after the header, so a crash in between leaves
        // only dead space, never a section the header still points at). Left in place they were dead weight, and the next
        // build appended a second section after them.
        if (ftruncate(fd_, BloomSectionFileOffset(header_.block_count)) != 0) {
            spdlog::warn("[CATIDX] - Could not cut the dropped bitmap section off the file");
        }
    }
    dirty_.insert(block_index);
}

bool CatIdxFile::FlushAllDirty() {
    if (dirty_.empty()) return true;
    std::vector<uint64_t> blocks(dirty_.begin(), dirty_.end());
    std::sort(blocks.begin(), blocks.end()); // block_count then moves once, and the writes run in file order
    bool all_written = true;
    for (uint64_t b : blocks) all_written &= FlushBlock(b);
    return all_written;
}

bool CatIdxFile::FlushDirtyForTests() {
    std::lock_guard<std::mutex> lock(mutex_);
    bool ok = FlushAllDirty();
    if (old_ != nullptr) ok &= old_->FlushDirtyForTests();
    return ok;
}

uint64_t CatIdxFile::BlockWritesForTests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return block_writes_;
}

bool CatIdxFile::FlushBlock(uint64_t block_index) {
    auto it = cache_.find(block_index);
    if (it == cache_.end() || dirty_.count(block_index) == 0) return true;
    EnsureDirtyOnDisk(); // covers the bloom-block and block_count header writes below
    off_t offset = BloomSectionFileOffset(block_index);
    size_t bytes = header_.tracked_column_count * sizeof(BloomEntry);

    // pwrite past the current end-of-file is standard sparse-file growth on
    // Linux -- no ftruncate needed first (this codebase already relies on
    // that pattern elsewhere for data files).
    ssize_t written = pwrite(fd_, it->second.data(), bytes, offset);
    if (written != static_cast<ssize_t>(bytes)) {
        // The in-memory cache_ entry is now ahead of what's on disk, and stays dirty: the caller does not drop it
        // (eviction) or does not call the index clean (MarkClean, FinishRebuild), and the next flush retries.
        spdlog::error("[CATIDX] - Short/failed write to block {}", block_index);
    }

    // This is the only place a never-touched block's existence becomes
    // durable -- moved here from EnsureBlockLoaded so a pure read
    // (MightContain) never bumps block_count/rewrites the header. Only a block
    // that was changed is ever written. Guarded on the data write
    // actually having succeeded (Minor #6) -- a short/failed write must not
    // be recorded as if it durably landed.
    if (written != static_cast<ssize_t>(bytes)) return false;
    if (block_index >= header_.block_count) {
        header_.block_count = static_cast<uint32_t>(block_index + 1);
        // A lost block_count makes a reopen read this block as never written (all zero: false negatives).
        if (pwrite(fd_, &header_, sizeof(header_), 0) != static_cast<ssize_t>(sizeof(header_))) {
            spdlog::error("[CATIDX] - Short/failed header write recording block {}", block_index);
            return false;
        }
    }
    dirty_.erase(block_index);
    ++block_writes_;
    return true;
}

void CatIdxFile::UpdateRow(uint64_t row_index, const std::vector<CatIdxObservation> &observations) {
    std::lock_guard<std::mutex> lock(mutex_);
    // Not rebuilding: this one compare. A keep-old rebuild updates the old index first (it gets every UpdateRow). A
    // running rebuild folds this row later, from the data file, unless a parallel group already folded it.
    if (frontier_ != kNoRebuild) [[unlikely]] {
        if (old_ != nullptr) old_->UpdateRow(row_index, observations);
        if (row_index >= frontier_ && fold_.FoldedEnd(row_index) <= row_index) return;
    }
    UpdateRowLocked(row_index, observations, /*write_through=*/false);
}

void CatIdxFile::RebuildFoldRow(uint64_t row_index, const std::vector<CatIdxObservation> &observations) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ == kNoRebuild || row_index < frontier_) return; // not rebuilding, or already folded
    UpdateRowLocked(row_index, observations, /*write_through=*/true); // the builder is told of a failed write
}

void CatIdxFile::UpdateRowLocked(uint64_t row_index, const std::vector<CatIdxObservation> &observations, bool write_through) {
    uint64_t block_index = BlockIndexForRow(row_index, rows_per_block_);
    EnsureBlockLoaded(block_index);
    MarkBlockDirty(block_index);

    auto &entries = cache_[block_index];
    for (const auto &obs : observations) {
        if (!obs.is_present || obs.column_idx >= header_.tracked_column_count) continue;
        BloomSetBits(entries[obs.column_idx].data(),
                     BloomValueOfEncoded(obs.column_idx, obs.encoded_value.data(), obs.encoded_value.size()));
    }
    if (write_through) static_cast<void>(FlushBlock(block_index)); // a failed write is logged and the block stays dirty
}

void CatIdxFile::UpdateRows(const CatIdxFoldView &view) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild) [[unlikely]] { // same rules as UpdateRow, row by row
        if (old_ != nullptr) old_->UpdateRows(view);
        static_cast<void>(FoldBatchLocked(view, [this](uint64_t row) { return row < frontier_ || fold_.FoldedEnd(row) > row; }, false));
        return;
    }
    static_cast<void>(FoldBatchLocked(view, [](uint64_t) { return true; }, false)); // written later: see MarkBlockDirty
}

bool CatIdxFile::RebuildFoldRows(const CatIdxFoldBatch &batch) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ == kNoRebuild) return true;
    return FoldBatchLocked(batch.View(), [this](uint64_t row) { return row >= frontier_; }, true); // below F: already folded
}

template <class Keep>
bool CatIdxFile::FoldBatchLocked(const CatIdxFoldView &view, Keep keep, bool write_through) {
    bool all_written = true;
    std::vector<BloomEntry> *entries = nullptr;
    uint64_t block_index = 0;
    const uint32_t column_limit = std::min(view.column_limit, header_.tracked_column_count);
    size_t value_begin = 0;
    for (size_t i = 0; i < view.rows; value_begin = view.value_end[i], ++i) {
        const uint64_t row_index = view.row_index[i];
        if (!keep(row_index)) continue;
        const uint64_t b = BlockIndexForRow(row_index, rows_per_block_);
        if (entries == nullptr || b != block_index) {
            // A block leaving the cache is written first (EvictIfOverCapacity), so a reload reads what was folded.
            EnsureBlockLoaded(b);
            MarkBlockDirty(b);
            entries = &cache_[b];
            block_index = b;
        }
        for (size_t v = value_begin; v < view.value_end[i]; ++v) {
            const CatIdxBloomValue &value = view.values[v];
            if (value.ColumnIdx() >= column_limit) continue;
            BloomSetBits((*entries)[value.ColumnIdx()].data(), value);
        }
    }
    if (write_through) all_written &= FlushAllDirty();
    return all_written;
}

bool CatIdxFile::MightContain(uint64_t block_index, uint32_t column_idx, const std::string &encoded_value) {
    if (pending_ && pending_->IsPending(block_index)) return true;   // outstanding index update: the caller scans
    std::lock_guard<std::mutex> lock(mutex_);
    if (column_idx >= header_.tracked_column_count) return true; // no bloom for this column -- caller must real-scan
    if ((block_index + 1) * rows_per_block_ > frontier_) { // not rebuilt yet: the old bloom, or real-scan
        return old_ == nullptr || old_->MightContain(block_index, column_idx, encoded_value);
    }
    EnsureBlockLoaded(block_index);
    auto &entries = cache_[block_index];
    return BloomCheckBits(entries[column_idx].data(),
                          BloomValueOfEncoded(column_idx, encoded_value.data(), encoded_value.size()));
}

namespace {
std::atomic<size_t> g_bitmap_write_cap_for_tests{SIZE_MAX};
std::atomic<size_t> g_bitmap_write_fail_after_for_tests{SIZE_MAX};

// Writes all of [data, data + len) at offset with as many pwrite calls as it takes (one call returns at most 0x7ffff000
// bytes on Linux). total_written counts the bytes the caller has written so far (the test knob can fail the write at a
// given point). false = a call failed or wrote nothing.
bool PwriteAll(int fd, const char *data, size_t len, off_t offset, size_t &total_written) {
    while (len > 0) {
        size_t want = std::min(len, g_bitmap_write_cap_for_tests.load(std::memory_order_relaxed));
        const size_t fail_after = g_bitmap_write_fail_after_for_tests.load(std::memory_order_relaxed);
        if (fail_after != SIZE_MAX) {
            if (total_written >= fail_after) return false;
            want = std::min(want, fail_after - total_written);
        }
        const ssize_t n = pwrite(fd, data, want, offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) return false;
        data += n;
        offset += n;
        len -= static_cast<size_t>(n);
        total_written += static_cast<size_t>(n);
    }
    return true;
}
} // namespace

void CatIdxFile::SetBitmapWriteLimitsForTests(size_t max_bytes_per_call, size_t fail_after_bytes) {
    g_bitmap_write_cap_for_tests.store(max_bytes_per_call, std::memory_order_relaxed);
    g_bitmap_write_fail_after_for_tests.store(fail_after_bytes, std::memory_order_relaxed);
}

bool CatIdxFile::AppendBitmapSection(const std::unordered_map<uint32_t, std::map<std::string, std::vector<uint64_t>>> &columns,
                                     std::optional<uint64_t> built_at_write_count) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild) {
        spdlog::warn("[CATIDX] - Not appending a bitmap section while the index is being rebuilt");
        return false;
    }
    if (built_at_write_count.has_value() && *built_at_write_count != write_count_) {
        spdlog::info("[CATIDX] - Not appending a bitmap section: the year was written to while its rows were scanned");
        return false;
    }
    EnsureDirtyOnDisk(); // covers the bitmap-section append and its header commit
    // The section starts where the bloom blocks end, and block_count only counts blocks that were written.
    if (!FlushAllDirty()) {
        spdlog::error("[CATIDX] - Could not write the changed bloom blocks before the bitmap-section append; not committing");
        return false;
    }

    struct stat st{};
    if (fstat(fd_, &st) != 0) {
        // st.st_size is the append offset -- appending at a garbage offset
        // would land directory bytes on top of the bloom section. Bail; the
        // next bitmap build pass retries (HasBitmapSection() is still false).
        spdlog::error("[CATIDX] - fstat failed before bitmap-section append; not committing");
        return false;
    }
    // The section starts where the bloom blocks end. Anything past that is a dead section (dropped by a write; builds before
    // 2026-10-30 left its bytes in the file): cut off, not built after.
    const off_t append_offset = BloomSectionFileOffset(header_.block_count);
    if (st.st_size > append_offset && ftruncate(fd_, append_offset) != 0) {
        spdlog::error("[CATIDX] - Could not cut a dead bitmap section off the file before appending; not committing");
        return false;
    }

    // Every surviving column's directory back-to-back, ONE header commit for the whole bitmap build pass, not one per
    // column. Committing after each column individually used to mean only the FIRST column's write was crash-safe: once
    // header_.bitmap_section_offset went non-zero after that first commit, a crash during a LATER column's write left torn
    // bytes INSIDE the already-committed, scannable range (LookupExact's scan loop has no way to tell a torn block from a
    // real one). The header is still written last, after one fdatasync of everything. The column blocks themselves are
    // written one at a time: the whole section as one string was a second copy of the accumulators (Mystic, 31.5M rows x
    // 80 columns: peak 45.7 GB for a 20 GB section), and one pwrite of it was cut at 2 GB by the kernel.
    //
    // Per-column block layout (concatenated, LookupExact already scans
    // multiple such blocks until EOF): [columnIdx u32][entryCount u32]
    //   then per entry, sorted by encoded value bytes for binary search:
    //   [valueLen u32][valueBytes][rowCount u32][rowIndices: u64 * rowCount]
    std::string buf;
    off_t position = append_offset;
    size_t total_written = 0;
    for (const auto &[column_idx, value_to_rows] : columns) {
        buf.clear();
        buf.append(reinterpret_cast<const char*>(&column_idx), sizeof(column_idx));
        uint32_t entry_count = static_cast<uint32_t>(value_to_rows.size());
        buf.append(reinterpret_cast<const char*>(&entry_count), sizeof(entry_count));

        for (const auto &[value, rows] : value_to_rows) { // std::map iterates sorted by key -- binary-searchable on disk
            uint32_t value_len = static_cast<uint32_t>(value.size());
            buf.append(reinterpret_cast<const char*>(&value_len), sizeof(value_len));
            buf.append(value);
            uint32_t row_count = static_cast<uint32_t>(rows.size());
            buf.append(reinterpret_cast<const char*>(&row_count), sizeof(row_count));
            buf.append(reinterpret_cast<const char*>(rows.data()), rows.size() * sizeof(uint64_t));
        }
        if (!PwriteAll(fd_, buf.data(), buf.size(), position, total_written)) {
            // Cut back to the size before the append: nothing is committed, and the bytes written so far must not stay as
            // dead space in the file (every later attempt would add its own).
            spdlog::error("[CATIDX] - Failed bitmap-section write at {} bytes; not committing", total_written);
            if (ftruncate(fd_, append_offset) != 0) spdlog::warn("[CATIDX] - Could not cut the partial bitmap section off the file");
            return false;
        }
        position += static_cast<off_t>(buf.size());
    }
    fdatasync(fd_);

    // Commit point: only now does the header admit this section exists.
    if (header_.bitmap_section_offset == 0) {
        header_.bitmap_section_offset = static_cast<uint64_t>(append_offset);
    }
    [[maybe_unused]] ssize_t header_written = pwrite(fd_, &header_, sizeof(header_), 0);
    fdatasync(fd_);
    return true;
}

std::optional<std::vector<uint64_t>> CatIdxFile::LookupExact(uint32_t column_idx, const std::string &encoded_value) {
    // A pending row is in the data but not in the directory (only its fold, through FlushBlock, invalidates the section):
    // no directory answer while any row of the year is pending. The process-wide load first; the map's mutex only then.
    if (pending_ && xstore::PendingMaps::AnyPending() && pending_->PendingBlockCount() != 0) return std::nullopt;
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild) { // see HasBitmapSection
        return old_ != nullptr ? old_->LookupExact(column_idx, encoded_value) : std::nullopt;
    }
    if (header_.bitmap_section_offset == 0) return std::nullopt;

    struct stat st{};
    if (fstat(fd_, &st) != 0) return std::nullopt;
    off_t pos = static_cast<off_t>(header_.bitmap_section_offset);

    // Every read is bounds-checked against the real file size AND its return
    // value verified before the bytes are used. value_len/row_count come
    // straight off disk, so a truncated or corrupt directory would otherwise
    // turn a garbage length into a multi-gigabyte allocation (or bad_alloc)
    // on the query path. Any anomaly bails to nullopt, which every caller
    // already handles as "no directory answer" by falling back to
    // bloom+real-scan -- always correct, just unaccelerated.
    auto fits = [&](size_t n) {
        return pos >= 0 && pos <= st.st_size && n <= static_cast<size_t>(st.st_size - pos);
    };
    auto read_at = [&](void *dst, size_t n) {
        if (!fits(n)) return false;
        if (pread(fd_, dst, n, pos) != static_cast<ssize_t>(n)) return false;
        pos += static_cast<off_t>(n);
        return true;
    };

    while (pos < st.st_size) {
        uint32_t col = 0;
        uint32_t entry_count = 0;
        if (!read_at(&col, sizeof(col))) return std::nullopt;
        if (!read_at(&entry_count, sizeof(entry_count))) return std::nullopt;

        for (uint32_t i = 0; i < entry_count; ++i) {
            uint32_t value_len = 0;
            uint32_t row_count = 0;
            if (!read_at(&value_len, sizeof(value_len))) return std::nullopt;
            if (!fits(value_len)) return std::nullopt; // check BEFORE allocating
            std::string value(value_len, '\0');
            if (!read_at(value.data(), value_len)) return std::nullopt;
            if (!read_at(&row_count, sizeof(row_count))) return std::nullopt;
            const size_t row_bytes = static_cast<size_t>(row_count) * sizeof(uint64_t);
            if (!fits(row_bytes)) return std::nullopt; // check BEFORE allocating

            if (col == column_idx && value == encoded_value) {
                std::vector<uint64_t> rows(row_count);
                if (!read_at(rows.data(), row_bytes)) return std::nullopt;
                return rows;
            }
            pos += static_cast<off_t>(row_bytes);
        }
    }
    return std::nullopt;
}

void CatIdxFile::MarkDirtyOnDisk() {
    header_.dirty = 1;
    if (pwrite(fd_, &header_, sizeof(header_), 0) == static_cast<ssize_t>(sizeof(header_)) && fdatasync(fd_) == 0) {
        dirty_on_disk_ = true;
        ++dirty_mark_writes_;
        return;
    }
    // Log-and-continue: inserts must not fail; the next write retries (dirty_on_disk_ stays false). header_.dirty
    // stays 1 in memory: a failed pwrite/fdatasync may still have put the 1 on disk, and any later header write
    // must not turn that into a 0 over index content that was not marked.
    spdlog::error("[CATIDX] - Failed to persist dirty flag");
}

void CatIdxFile::MarkDirty() {
    std::lock_guard<std::mutex> lock(mutex_);
    EnsureDirtyOnDisk();
}

bool CatIdxFile::MarkClean() {
    std::lock_guard<std::mutex> lock(mutex_);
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

bool CatIdxFile::BeginRebuild(uint32_t new_tracked_column_count) {
    std::lock_guard<std::mutex> lock(mutex_);
    return BeginRebuildLocked(new_tracked_column_count);
}

BeginRebuildResult CatIdxFile::BeginLiveRebuild(uint32_t new_tracked_column_count) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild) return BeginRebuildResult::kAlreadyRebuilding; // another builder owns it: touch nothing
    return BeginKeepOldLocked(new_tracked_column_count) ? BeginRebuildResult::kStarted : BeginRebuildResult::kFailed;
}

void CatIdxFile::AdoptOpenState(CatIdxFile &from) noexcept {
    fd_ = from.fd_;
    header_ = from.header_;
    width_.store(header_.tracked_column_count, std::memory_order_release);
    rows_per_block_ = from.rows_per_block_;
    dirty_on_disk_ = from.dirty_on_disk_;
    cache_ = std::move(from.cache_);
    lru_order_ = std::move(from.lru_order_);
    dirty_ = std::move(from.dirty_);        // unwritten blocks go with the file they belong to
    cached_bytes_ = from.cached_bytes_;     // the process-wide count is unchanged: the bytes only changed owner
    from.cached_bytes_ = 0;
    // path_ stays empty: the name now belongs to the new file (the old one is unlinked and never begins a rebuild).
}

// Same steps as ZoneMapFile::BeginKeepOldLocked. rows_per_block_ is a member derived from the row length, unchanged.
bool CatIdxFile::BeginKeepOldLocked(uint32_t new_tracked_column_count) {
    EnsureDirtyOnDisk();
    if (!dirty_on_disk_ || path_.empty()) {
        spdlog::error("[CATIDX] - Cannot mark the index dirty before a rebuild; keeping it as it is");
        return false;
    }
    CatIdxFileHeader fresh{}; // no blocks, no bitmap section
    fresh.tracked_column_count = new_tracked_column_count;
    fresh.dirty = 1;
    // Allocated before the rename: from the rename to the end of this function nothing may throw (AdoptOpenState only
    // moves; the clears and stores are noexcept), so the object can never be left half switched.
    auto old = std::make_unique<CatIdxFile>();
    const int new_fd = CreateIndexReplacement(path_, &fresh, sizeof(fresh));
    if (new_fd < 0) return false;
    old->AdoptOpenState(*this);
    old_ = std::move(old);
    fd_ = new_fd;
    header_ = fresh;
    width_.store(header_.tracked_column_count, std::memory_order_release);
    dirty_on_disk_ = true;
    ++dirty_mark_writes_;
    DropCache(); // keep-old: the blocks went to old_ (AdoptOpenState); in place: the file was just truncated
    frontier_ = 0;
    fold_.Reset(0, 0);
    old_width_.store(old_->header_.tracked_column_count, std::memory_order_release);
    rebuilding_.store(true, std::memory_order_release);
    return true;
}

bool CatIdxFile::BeginRebuildLocked(uint32_t new_tracked_column_count) {
    // Owner rule: the index is dirty on disk before it is truncated. A failure here changes nothing.
    EnsureDirtyOnDisk();
    if (!dirty_on_disk_) {
        spdlog::error("[CATIDX] - Cannot mark the index dirty before a rebuild; keeping it as it is");
        return false;
    }
    if (ftruncate(fd_, 0) != 0) {
        spdlog::error("[CATIDX] - Cannot truncate the index for a rebuild ({}); keeping it as it is", strerror(errno));
        return false;
    }
    // From here the old content is gone, so the rebuild state is entered whatever happens. The bitmap section goes
    // with it; bitmap build rebuilds it once the rebuild is over.
    header_ = CatIdxFileHeader{};
    header_.tracked_column_count = new_tracked_column_count;
    width_.store(header_.tracked_column_count, std::memory_order_release);
    header_.dirty = 1;
    dirty_on_disk_ = false;
    if (pwrite(fd_, &header_, sizeof(header_), 0) == static_cast<ssize_t>(sizeof(header_)) && fdatasync(fd_) == 0) {
        dirty_on_disk_ = true;
        ++dirty_mark_writes_;
    } else {
        // The file may now be too short for a header: a start reads that as stale. Every write retries the header
        // through EnsureDirtyOnDisk, and FinishRebuild refuses to end the rebuild until it is durable.
        spdlog::error("[CATIDX] - Failed to write the fresh header of a rebuild");
    }
    DropCache(); // keep-old: the blocks went to old_ (AdoptOpenState); in place: the file was just truncated
    frontier_ = 0;
    fold_.Reset(0, 0);
    rebuilding_.store(true, std::memory_order_release);
    return true;
}

void CatIdxFile::EnterUntrustedRebuildState() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild) return;
    frontier_ = 0;
    rebuilding_.store(true, std::memory_order_release);
}

void CatIdxFile::AdvanceFrontier(uint64_t new_frontier) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild && new_frontier > frontier_) frontier_ = new_frontier;
}

void CatIdxFile::SetLiveFoldGroups(uint64_t group_rows, uint64_t total_rows) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ != kNoRebuild) fold_.Reset(group_rows, total_rows);
}

uint64_t CatIdxFile::MarkFolded(uint64_t begin, uint64_t end) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ == kNoRebuild || !fold_.Active()) return frontier_;
    const uint64_t watermark = fold_.MarkFolded(begin, end);
    if (watermark > frontier_) frontier_ = watermark;
    return frontier_;
}

bool CatIdxFile::FinishRebuild() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (frontier_ == kNoRebuild) return true;
    EnsureDirtyOnDisk();
    if (!dirty_on_disk_) {
        spdlog::error("[CATIDX] - The rebuilt index has no durable header yet; it stays in rebuild");
        return false;
    }
    if (!FlushAllDirty()) {
        spdlog::error("[CATIDX] - The rebuilt index has blocks that could not be written yet; it stays in rebuild");
        return false;
    }
    frontier_ = kNoRebuild;
    fold_.Reset(0, 0);
    old_width_.store(0, std::memory_order_release);
    if (old_ != nullptr) { // unlinked: nothing to write its unwritten blocks to
        std::lock_guard<std::mutex> old_lock(old_->mutex_);
        old_->DropCache();
    }
    old_.reset(); // closes the old (unlinked) file
    rebuilding_.store(false, std::memory_order_release);
    return true;
}

uint64_t CatIdxFile::DirtyMarkWritesForTests() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return dirty_mark_writes_;
}

CatIdxFile::~CatIdxFile() {
    if (fd_ >= 0) {
        try {
            if (!FlushAllDirty()) spdlog::error("[CATIDX] - Closing with bloom blocks that could not be written; the next start rebuilds");
        } catch (...) { // a destructor must not throw; the dirty flag is on disk, so a start rebuilds the index
        }
        close(fd_);
    }
    xstore::SidecarCacheSub(cached_bytes_);
}

std::mutex XStore::catidx_registry_mutex_;
std::unordered_map<std::string, std::unique_ptr<CatIdxFile>> XStore::catidx_registry_;
std::vector<std::string> XStore::catidx_registry_lru_;
std::vector<std::unique_ptr<CatIdxFile>> XStore::catidx_registry_retired_;

namespace {
bool catidx_over_cap_warned = false; // guarded by catidx_registry_mutex_: one warning per over-cap episode
} // namespace

CatIdxFile& XStore::GetOrOpenCatIdx(std::string_view db_base_path, unsigned short year, uint16_t row_length,
                                     uint32_t tracked_column_count) {
    std::lock_guard<std::mutex> lock(catidx_registry_mutex_);
    return GetOrOpenCatIdxLocked(db_base_path, year, row_length, tracked_column_count);
}

CatIdxFile::Pin XStore::PinCatIdx(std::string_view db_base_path, unsigned short year, uint16_t row_length,
                                  uint32_t tracked_column_count) {
    std::lock_guard<std::mutex> lock(catidx_registry_mutex_);
    return CatIdxFile::Pin(&GetOrOpenCatIdxLocked(db_base_path, year, row_length, tracked_column_count));
}

// Same lock rules as GetOrOpenZoneMapLocked: registry -> file order, and this per-insert path never takes a file mutex.
CatIdxFile& XStore::GetOrOpenCatIdxLocked(std::string_view db_base_path, unsigned short year, uint16_t row_length,
                                          uint32_t tracked_column_count) {
    std::string key = fmt::format("{}/{}", db_base_path, year);

    auto it = catidx_registry_.find(key);
    if (it != catidx_registry_.end()) {
        catidx_registry_lru_.erase(std::remove(catidx_registry_lru_.begin(), catidx_registry_lru_.end(), key),
                                    catidx_registry_lru_.end());
        catidx_registry_lru_.push_back(key);
        return *it->second;
    }

    // Same refusal as GetOrOpenZoneMapLocked: its files are being removed.
    if (RemovalCovers(key)) throw std::runtime_error(fmt::format("{}.catidx is being removed", key));

    if (!catidx_registry_retired_.empty()) SweepRetired(catidx_registry_retired_);

    // Pinned and rebuilding entries are never evicted: their holder has a pointer, and a cold reopen of a half-built
    // file would trust blocks the builder has not reached. Grows past the cap only while every entry is held.
    while (catidx_registry_.size() >= XStoreTunables::CATIDX_REGISTRY_CAP) {
        auto victim = std::find_if(catidx_registry_lru_.begin(), catidx_registry_lru_.end(),
                                   [](const std::string &k) { return catidx_registry_.at(k)->Evictable(); });
        if (victim == catidx_registry_lru_.end()) {
            if (!catidx_over_cap_warned) {
                spdlog::warn("[CATIDX] - Every one of {} open index files is pinned or being rebuilt; growing past the cap",
                             catidx_registry_.size());
                catidx_over_cap_warned = true;
            }
            break;
        }
        catidx_registry_.erase(*victim); // ~CatIdxFile() writes the blocks still dirty, then closes the fd
        catidx_registry_lru_.erase(victim);
    }
    if (catidx_registry_.size() < XStoreTunables::CATIDX_REGISTRY_CAP) catidx_over_cap_warned = false;

    auto catidx = std::make_unique<CatIdxFile>();
    std::string path = fmt::format("{}/{}.catidx", db_base_path, year);
    if (!catidx->Open(path, row_length, tracked_column_count)) {
        spdlog::error("[CATIDX] - Unable to open {}", path);
        throw std::runtime_error(fmt::format("CatIdxFile::Open failed for {}", path));
    }
    CatIdxFile &ref = *catidx;
    // Before the object is shared (AttachPending is a plain write): the year's one map, shared with the zone map.
    ref.AttachPending(xstore::PendingMaps::For(key, ref.RowsPerBlockValue()));
    catidx_registry_.emplace(key, std::move(catidx));
    catidx_registry_lru_.push_back(key);
    return ref;
}

// Ignores pins, like the explicit erase in RebuildYearIndexes: neither may run while a builder or another pin holder is
// alive (today they run only in InitDB and in tests).
void XStore::ClearCatIdxRegistryForTests() {
    xstore::Indexer::Instance().WaitIdle(std::chrono::seconds(30));   // a pool pass holds pins
    std::lock_guard<std::mutex> lock(catidx_registry_mutex_);
    catidx_registry_.clear();
    catidx_registry_lru_.clear();
    catidx_registry_retired_.clear();
    xstore::PendingMaps::ClearForTests();
}

namespace {
std::atomic<uint64_t> &bitmap_year_scans_started() {
    static std::atomic<uint64_t> n{0};
    return n;
}
}  // namespace

uint64_t XStore::BitmapYearScansStarted() { return bitmap_year_scans_started().load(std::memory_order_relaxed); }

const XStore::BitmapDeferral *XStore::BitmapDeferralFor(const std::string &db_base_path, unsigned short year) const {
    const auto it = bitmap_deferrals_.find(fmt::format("{}/{}", db_base_path, year));
    return it == bitmap_deferrals_.end() ? nullptr : &it->second;
}

std::chrono::steady_clock::time_point XStore::EarliestBitmapRetry() const {
    auto earliest = std::chrono::steady_clock::time_point::max();
    for (const auto &[key, deferral] : bitmap_deferrals_) {
        if (!deferral.permanent) earliest = std::min(earliest, deferral.retry_at);
    }
    return earliest;
}

bool XStore::BuildOneYearBitmapSection(const std::string &db_base_path, unsigned short year, uint16_t row_length,
                                   uint32_t tracked_column_count) {
    // The range-lock and freeze-map key (plan amendment F6): the exact CachedYearFilePath string.
    const std::string &data_path = CachedYearFilePath(db_base_path, year);
    if (!std::filesystem::exists(data_path)) return true;
    const std::shared_ptr<const xstore::layout::RowLayout> layout = LayoutOfDbDir(db_base_path);
    if (layout == nullptr || layout->RowLength() != row_length) {
        // No readable .CFG (the DB is being removed) or a caller's row length that is not the DB's: nothing to build.
        spdlog::warn("[CATIDX] - Bitmap build of {}/{} skipped: no layout of row length {} for the DB", db_base_path, year, row_length);
        return true;
    }

    // Pinned for the whole scan: the section is a snapshot of the rows as the scan reads them, so it must be committed
    // only if no bloom block was written meanwhile (a write into the year during the scan is in the bloom but not in the
    // snapshot, and with no section yet nothing invalidates it). The write count is in memory; the pin keeps this object
    // the one every writer uses. It costs one registry entry kept out of eviction for the scan.
    CatIdxFile::Pin catidx = PinCatIdx(db_base_path, year, row_length, tracked_column_count);
    if (catidx->HasBitmapSection()) return true; // already bitmapped, idempotent no-op
    if (catidx->Rebuilding()) return true; // retried next pass; AppendBitmapSection refuses too
    const uint64_t write_count_before_scan = catidx->WriteCount();

    struct stat st{};
    struct Fd {
        int fd;
        ~Fd() {
            if (fd >= 0) close(fd);
        }
    } data{open(data_path.c_str(), O_RDONLY | O_CLOEXEC)};
    const int fd = data.fd;
    if (fd < 0 || fstat(fd, &st) != 0) return true;
    uint64_t total_rows = row_length > 0 ? static_cast<uint64_t>(st.st_size) / row_length : 0;
    bitmap_year_scans_started().fetch_add(1, std::memory_order_relaxed);

    // {column_idx: {encoded_value: [row_index...]}} -- abandoned (erased)
    // for a column the moment its distinct-value count crosses the cap, so
    // an over-cap column never gets AppendBitmapSection called for it and
    // stays bloom+real-scan-only, per the cardinality safety valve.
    std::unordered_map<uint32_t, std::map<std::string, std::vector<uint64_t>>> accumulators;
    std::unordered_set<uint32_t> abandoned_columns;
    for (uint32_t c = 0; c < tracked_column_count; ++c) accumulators[c];

    // The accumulators' bytes (upper bound) are reserved from the MemoryPool once they pass OPERATION_LEASE_MIN_BYTES, in
    // steps held until this function returns. Background work does not queue behind foreground requests: a step the pool
    // cannot give at once abandons the year (nothing appended; the caller retries soon).
    std::vector<std::shared_ptr<xstore::MemoryLease>> leases;
    std::vector<uint64_t> column_bytes(tracked_column_count, 0);
    uint64_t accumulated_bytes = 0;
    auto reserve_row = [&](uint32_t c) {
        accumulated_bytes += XStoreTunables::CATIDX_BITMAP_BUILD_BYTES_PER_ROW;
        column_bytes[c] += XStoreTunables::CATIDX_BITMAP_BUILD_BYTES_PER_ROW;
        if (accumulated_bytes < XStoreTunables::OPERATION_LEASE_MIN_BYTES ||
            accumulated_bytes <= leases.size() * XStoreTunables::CATIDX_BITMAP_BUILD_LEASE_STEP_BYTES) {
            return true;
        }
        std::shared_ptr<xstore::MemoryLease> step;
        const xstore::MemoryPool::Result got = xstore::AcquireOperationLease(
            XStoreTunables::CATIDX_BITMAP_BUILD_LEASE_STEP_BYTES, xstore::MemoryPool::Clock::now(), step);
        if (got != xstore::MemoryPool::Result::kGranted) return false;
        leases.push_back(std::move(step));
        return true;
    };

    // Read a slice of at most 1 MiB of rows at a time under its READ range lock (a freeze or thaw rewrites a block under its WRITE lock), through
    // the frozen-aware scan: holes are skipped, frozen blocks decoded once per slice (plan amendment D6).
    const uint64_t slice_rows = std::max<uint64_t>(1, (uint64_t{1} << 20) / row_length);
    std::vector<char> scan_buffer;
    bool refused = false;   // a lease step the pool would not give: the year is abandoned after the slice
    for (uint64_t slice_begin = 0; slice_begin < total_rows; slice_begin += slice_rows) {
        // Graceful shutdown must not wait out a multi-minute scan: abandon
        // the year (nothing was appended, so it is simply retried next start).
        // bg_cancel_: also a RemoveDB / RemoveDBFiles of this year waiting for the background thread to let go.
        // live_widen_pending_: a live widen was recorded; it runs on this thread, so bitmap build steps aside.
        if (bitmap_build_stop_flag_.load(std::memory_order_relaxed) ||
            bg_cancel_.load(std::memory_order_relaxed)) {
            return true;
        }
        if (live_widen_pending_.load(std::memory_order_relaxed)) {
            spdlog::info("[CATIDX] - Bitmap build of {}/{} stopped: a live widen is pending; resumes after it",
                         db_base_path, year);
            return true;
        }
        const uint64_t slice_end = std::min(total_rows, slice_begin + slice_rows);
        bool complete = false;
        {
            FileRangeLockGuard slice_lock(data_path, slice_begin * row_length, (slice_end - slice_begin) * row_length, FileRangeLock::LockType::READ);
            complete = xstore::frozen::ForEachDataRowFrozen(data_path, fd, slice_end, row_length, [&](uint64_t r, const char *row) {
                if (refused || row[0] == 0) return;
                for (uint32_t c = 0; c < tracked_column_count; ++c) {
                    if (abandoned_columns.count(c) > 0) continue;
                    // An unset (null) column is skipped, like the bloom (live inserts and rebuilds): it is not a value, and it
                    // does not count towards CATIDX_MAX_BITMAP_DISTINCT_VALUES. The key is the bloom's (AppendCatIdxKey).
                    xstore::layout::Cell cell;
                    if (!layout->Load(row, c, &cell)) continue;
                    std::string enc;
                    xstore::layout::RowLayout::AppendCatIdxKey(enc, cell);
                    if (!reserve_row(c)) {
                        refused = true;
                        return;
                    }
                    auto &bucket = accumulators[c][enc];
                    bucket.push_back(r);
                    if (accumulators[c].size() > XStoreTunables::CATIDX_MAX_BITMAP_DISTINCT_VALUES) {
                        accumulators[c].clear(); // free immediately, don't keep building a disqualified column
                        abandoned_columns.insert(c);
                        // Steps already taken stay held to the end (conservative); no further step is taken for the dropped rows.
                        accumulated_bytes -= column_bytes[c];
                        column_bytes[c] = 0;
                    }
                }
            }, slice_begin, &scan_buffer);
        }
        if (refused) {
            // The step the pool refused: what the accumulators would hold with it. The pass logs and schedules the retry.
            last_bitmap_need_bytes_ = (leases.size() + 1) * XStoreTunables::CATIDX_BITMAP_BUILD_LEASE_STEP_BYTES;
            return false;
        }
        if (!complete) {
            // A section that misses rows would make FindByValue drop matches: nothing is appended, the next start retries.
            // Once per year file and process: the build is retried every pass.
            static std::mutex logged_mutex;
            static std::unordered_set<std::string> logged;
            const std::lock_guard<std::mutex> logged_lock(logged_mutex);
            if (logged.insert(data_path).second) {
                spdlog::error("[CATIDX] - Bitmap build of {}/{} stopped: rows [{}, {}) could not be read (see earlier [FREEZE] lines for a frozen "
                              "block); retried later, logged once",
                              db_base_path, year, slice_begin, slice_end);
            }
            return true;
        }
    }

    std::unordered_map<uint32_t, std::map<std::string, std::vector<uint64_t>>> surviving;
    for (auto &[col, value_map] : accumulators) {
        if (abandoned_columns.count(col) > 0 || value_map.empty()) continue;
        surviving.emplace(col, std::move(value_map));
    }
    if (surviving.empty()) {
        // Every column abandoned or empty -- still mark this year bitmapped
        // (empty directory) so it isn't re-scanned every restart.
        surviving[0] = {};
    }

    // A cancel that came after the last check: the removal waiting for this year must not find a section appended. (The
    // background thread holds this year's key in bg_active_key_ throughout, so RemoveDB / RemoveDBFiles cannot remove and
    // re-create the year between the scan and the re-pin below: the bitmap always lands on the file that was scanned.)
    if (bg_cancel_.load(std::memory_order_relaxed)) return true;
    if (!catidx->AppendBitmapSection(surviving, write_count_before_scan)) {
        // Nothing was appended (the reason is logged by AppendBitmapSection: a write into the year during the scan, a
        // rebuild that began, or a failed write). Not "retry soon": the next pass, a poll interval later, tries again.
        spdlog::info("[CATIDX] - Bitmap build of {}/{} not appended; retried at the next pass", db_base_path, year);
    }
    return true;
}

void XStore::RebuildOneYearCatIdxBloom(const std::string &db_base_path, unsigned short year, uint16_t row_length,
                                        uint32_t tracked_column_count) {
    RebuildYearIndexes(db_base_path, year, row_length, tracked_column_count, /*need_zmap=*/false, /*need_catidx=*/true);
}

bool XStore::BuildColdBitmapSectionsForAllDbs(const std::string &data_store_dir,
                                              const std::function<std::chrono::steady_clock::time_point()> &now_fn) {
    const auto now = [&] { return now_fn ? now_fn() : std::chrono::steady_clock::now(); };
    unsigned short current_year = TimeStruct(static_cast<std::time_t>(std::time(nullptr)), XStore_Proto::SECOND).year;
    if (!std::filesystem::exists(data_store_dir)) return true;
    bool complete = true;
    for (auto &p : std::filesystem::directory_iterator(data_store_dir)) {
        if (!p.is_directory()) continue;
        // JoinPath, not p.path(): the spelling every request path uses (CachedDbBasePath), so registry keys and the
        // RemoveDB handshake key below match.
        const std::string db_base_path = JoinPath(data_store_dir, p.path().filename().string());

        // Reuse this XStore instance's own config loader (the same one
        // every other read path uses, e.g. ExistsAggregate/FindByValue in
        // XStore_Aggregates.cpp) rather than hand-rolling a config-file
        // parse. GetOrLoadCfg returns false for a directory that isn't a
        // real DB directory (e.g. the WAL/ sibling directory, which has no
        // matching .CFG file) -- skip those.
        XStore_Proto::ConfigStruct cfg_struct;
        std::string db_name = p.path().filename().string();
        if (!GetOrLoadCfg(db_name, db_base_path, cfg_struct)) continue;

        for (auto &f : std::filesystem::directory_iterator(db_base_path)) {
            // Bound shutdown latency: stop starting new year-scans once a
            // shutdown has been signaled, rather than blocking the
            // atexit-registered thread join until the whole remaining
            // corpus finishes. BuildOneYearBitmapSection also checks the flag
            // (before every 1 MiB slice, taken under a READ lock) and abandons the year in progress.
            if (bitmap_build_stop_flag_.load(std::memory_order_relaxed)) return false;
            std::string filename = f.path().filename().string();
            if (filename.size() < 7 || filename.substr(filename.size() - 7) != ".XSTORE") continue;
            unsigned short year;
            try { year = static_cast<unsigned short>(std::stoi(filename.substr(0, filename.size() - 7))); }
            catch (...) { continue; }
            if (year >= current_year) continue; // only cold (closed) years
            if (live_widen_pending_.load(std::memory_order_relaxed)) {
                spdlog::info("[CATIDX] - Bitmap build of {}/{} stopped: a live widen is pending; resumes after it",
                             db_base_path, year);
                return false;
            }

            // Handshake with RemoveDB / RemoveDBFiles (see bg_mutex_): a year being removed is not started, and a
            // removal waits until this year is done or abandoned (bg_cancel_).
            const BgEnter enter = EnterBackgroundYear(fmt::format("{}/{}", db_base_path, year));
            if (enter == BgEnter::kCancelled) return false;
            if (enter == BgEnter::kRemoving) continue;
            struct Leave {
                ~Leave() { XStore::LeaveBackgroundYear(); }
            } leave;
            // As in LiveWidenDb: the cfg above was read before this DB's earlier years; a DB removed, re-created or
            // grown since is not bitmapped with it (the next run reads it afresh).
            if (!CfgStillMatches(db_name, db_base_path, cfg_struct)) {
                complete = false;
                break;
            }
            const std::string year_key = fmt::format("{}/{}", db_base_path, year);
            if (const auto deferred = bitmap_deferrals_.find(year_key);
                deferred != bitmap_deferrals_.end() && (deferred->second.permanent || now() < deferred->second.retry_at)) {
                continue;   // deferred for lack of pool room: not before its backoff ends (never, if it cannot fit the pool at all)
            }
            if (BuildOneYearBitmapSection(db_base_path, year, static_cast<uint16_t>(cfg_struct.rowlength()),
                                          EffectiveTrackedColumnCount(cfg_struct))) {
                bitmap_deferrals_.erase(year_key);
            } else {
                // No room in the MemoryPool for the accumulators (nothing was appended). The other years go on.
                BitmapDeferral &deferral = bitmap_deferrals_[year_key];
                const bool first = deferral.attempts == 0;
                ++deferral.attempts;
                deferral.need_bytes = last_bitmap_need_bytes_;
                const uint64_t pool_limit = bitmap_pool_limit_for_tests_.value_or(0) != 0 ? *bitmap_pool_limit_for_tests_
                                                                                          : xstore::MemoryPool::Instance().Limit();
                if (deferral.need_bytes > pool_limit) {
                    deferral.permanent = true;
                    spdlog::warn("[CATIDX] - Bitmap build of {} skipped until the server restarts: its accumulators need at least {} MiB and the "
                                 "memory pool's limit is {} MiB (XSTORE_MEMORY_LIMIT_MB); FindByValue uses the bloom filter alone for this year",
                                 year_key, deferral.need_bytes >> 20, pool_limit >> 20);
                } else {
                    const uint64_t delay_sec = std::min<uint64_t>(XStoreTunables::LIVE_WIDEN_BITMAP_BUILD_RESUME_DELAY_SEC
                                                                      << std::min<uint32_t>(deferral.attempts - 1, 20),
                                                                  XStoreTunables::CATIDX_BITMAP_BUILD_POLL_INTERVAL_SEC);
                    deferral.retry_at = now() + std::chrono::seconds(delay_sec);
                    if (first) {
                        spdlog::warn("[CATIDX] - Bitmap build of {} deferred: the memory pool has no room for its accumulators (at least {} MiB); "
                                     "retried in {} s, with a longer wait after each failure. FindByValue uses the bloom filter alone until then",
                                     year_key, deferral.need_bytes >> 20, delay_sec);
                    } else {
                        spdlog::info("[CATIDX] - Bitmap build of {} deferred again (attempt {}); retried in {} s", year_key, deferral.attempts, delay_sec);
                    }
                }
            }
            // A cancel abandoned that year (its removal, or shutdown): the run is cut here, as the next Enter would.
            if (bg_cancel_.load(std::memory_order_relaxed)) return false;
        }
    }
    return complete;
}

std::thread XStore::bitmap_build_thread_;
std::atomic<bool> XStore::bitmap_build_stop_flag_{false};
std::atomic<bool> XStore::bitmap_build_enabled_{true};

void XStore::StartBitmapBuildThread(const std::string &data_store_dir) {
    // Minor #5: idempotency guard -- unlike StartWalWriters (whose callers
    // wrap it in std::call_once, see XStore_Management.cpp), this has no
    // built-in guard against a second call, which would operator= onto an
    // already-joinable std::thread and crash via std::terminate.
    static std::atomic<bool> already_started{false};
    if (already_started.exchange(true, std::memory_order_relaxed)) {
        spdlog::warn("[CATIDX] - StartBitmapBuildThread called more than once; ignoring");
        return;
    }

    bitmap_build_thread_ = std::thread([data_store_dir]() {
        XStore bitmap_build_store; // one instance for this thread's lifetime, same convention every ZMQ worker already follows
        BackgroundIndexSchedule schedule; // first bitmap build at start, as before
        const auto now = [] { return std::chrono::steady_clock::now(); };
        while (!XStore::bitmap_build_stop_flag_.load(std::memory_order_relaxed)) {
            bitmap_build_store.BackgroundIndexTick(data_store_dir, schedule, now);
            std::this_thread::sleep_for(std::chrono::seconds(XStoreTunables::LIVE_WIDEN_TICK_SEC));
        }
    });
    // Same atexit-at-spawn-time ordering argument as StartWalWriters: register
    // the join here so it runs before any static logger/queue teardown.
    std::atexit([]() { XStore::StopBitmapBuildThread(); });
}

// Widening and bitmap build share this one thread, so they never overlap (AppendBitmapSection racing a widen's reset
// would be unsafe); widening has priority. An exception must not end the thread (std::terminate): logged, retried next
// tick / interval.
void XStore::BackgroundIndexTick(const std::string &data_store_dir, BackgroundIndexSchedule &schedule,
                                 const std::function<std::chrono::steady_clock::time_point()> &now) {
    try {
        RunLiveWidenPass(now());
    } catch (const std::exception &e) {
        spdlog::error("[LIVE WIDEN] - Pass failed: {}", e.what());
    }
    if (bitmap_build_stop_flag_.load(std::memory_order_relaxed)) return;
    if (!bitmap_build_enabled_.load(std::memory_order_relaxed)) return;   // widening is all this thread does then
    // A recorded widen (in its quiet period, or waiting to retry): bitmap build is not started, so a flood of growths
    // costs nothing here. A record that outlives a pass keeps bitmap build waiting with it.
    // Any widen, due bitmap build or not, brings the next bitmap build forward to shortly after it: a widen drops the
    // widened years' bitmap sections, which only bitmap build rebuilds (until then FindByValue uses the bloom alone).
    if (live_widen_pending_.load(std::memory_order_relaxed)) {
        if (!schedule.bitmap_build_yielded) {
            schedule.bitmap_build_yielded = true;
            if (now() >= schedule.next_bitmap_build) {
                spdlog::info("[CATIDX] - Bitmap build deferred: a live widen is pending; resumes after it");
            }
        }
        return;
    }
    if (schedule.bitmap_build_yielded) {
        schedule.bitmap_build_yielded = false;
        schedule.next_bitmap_build = now() + std::chrono::seconds(XStoreTunables::LIVE_WIDEN_BITMAP_BUILD_RESUME_DELAY_SEC);
        spdlog::info("[CATIDX] - No live widen pending any more; bitmap build resumes in {} s",
                     XStoreTunables::LIVE_WIDEN_BITMAP_BUILD_RESUME_DELAY_SEC);
    }
    if (now() < schedule.next_bitmap_build) return;
    bool complete = true;
    try {
        complete = BuildColdBitmapSectionsForAllDbs(data_store_dir, now);
    } catch (const std::exception &e) {
        spdlog::error("[CATIDX] - Bitmap build pass failed: {}", e.what());
    }
    // A widen recorded during the pass: it abandoned its year (and logged which), or it had just finished. Either way
    // it runs again soon after the widen, which drops the widened years' bitmap sections anyway.
    if (live_widen_pending_.load(std::memory_order_relaxed)) {
        schedule.bitmap_build_yielded = true;
    } else if (!complete) {
        // A removal's cancel (or a DB changed under it) cut the run short: what it had not reached runs soon, not an
        // interval later.
        schedule.next_bitmap_build = now() + std::chrono::seconds(XStoreTunables::LIVE_WIDEN_BITMAP_BUILD_RESUME_DELAY_SEC);
    } else {
        // A year deferred for lack of pool room is retried when its backoff ends, which is sooner than the poll interval.
        schedule.next_bitmap_build = std::min(now() + std::chrono::seconds(XStoreTunables::CATIDX_BITMAP_BUILD_POLL_INTERVAL_SEC),
                                              EarliestBitmapRetry());
    }
}

void XStore::StopBitmapBuildThread() {
    {
        // Both under bg_mutex_: a removal's ResumeBackgroundWork reads the stop flag and writes bg_cancel_ under it, so
        // it cannot clear this cancel.
        std::lock_guard<std::mutex> lock(bg_mutex_);
        bitmap_build_stop_flag_.store(true, std::memory_order_relaxed);
        bg_cancel_.store(true, std::memory_order_relaxed); // a running widen stops at its next chunk (left dirty)
    }
    if (bitmap_build_thread_.joinable()) {
        bitmap_build_thread_.join();
    }
}
