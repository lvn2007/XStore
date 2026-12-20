#include "include/XStore/XStore_FreezeMap.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <string_view>

#include <spdlog/spdlog.h>

#include "include/XStore/XStore_Crc32c.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_WalRing.h"

namespace xstore::frozen {
namespace {

constexpr uint32_t FRZ_MAGIC = 0x315A5246;   // 'FRZ1'
constexpr uint32_t FRZ_VERSION = 1;

struct FrzHeader {
    uint32_t magic = FRZ_MAGIC;
    uint32_t version = FRZ_VERSION;
    uint32_t row_length = 0;
    uint32_t parts = 0;
    uint64_t total_rows = 0;
    uint64_t count = 0;
    uint32_t crc = 0;   // over the header (crc = 0) and the entries
    uint32_t pad = 0;
};
static_assert(sizeof(FrzHeader) == 40);

struct FrzEntry {
    uint64_t block;
    uint64_t sequence;
    uint32_t image_length;
    uint32_t pad;
};
static_assert(sizeof(FrzEntry) == 24);

bool SyncDirectoryOf(const std::string &path) { return walring::FsyncDirectory(std::filesystem::path(path).parent_path().string()); }

uint32_t FrzCrc(FrzHeader header, const std::vector<FrzEntry> &entries) {
    header.crc = 0;
    uint32_t crc = Crc32cInit();
    crc = Crc32cUpdate(crc, &header, sizeof header);
    if (!entries.empty()) crc = Crc32cUpdate(crc, entries.data(), entries.size() * sizeof(FrzEntry));
    return Crc32cFinal(crc);
}

// F1: an image length read from disk is used only when it fits the block: at least a header, at most the block's raw bytes (computed in 64 bits).
bool ImageFits(const Geometry &g, uint64_t block, uint64_t image_length) { return image_length >= BLOCK_HEADER_BYTES && image_length <= g.ByteLength(block); }

// Everything the header of a freezable block's image must say, checked without reading the payload (the magic is checked by the caller).
bool PlausibleHeader(const Geometry &g, uint64_t block, const BlockHeader &h) {
    return h.version == BlockVersionOf(h.codec) && KnownCodec(h.codec) && KnownFlags(h.codec, h.flags) && h.raw_length == g.ByteLength(block) && h.row_count == g.RowCount(block) &&
           ImageFits(g, block, uint64_t{BLOCK_HEADER_BYTES} + h.compressed_length);
}

}  // namespace

FreezeMap::FreezeMap(std::string data_path, uint16_t row_length, uint64_t total_rows)
    : data_path_(std::move(data_path)),
      geometry_(Geometry::For(row_length)),
      total_rows_(total_rows),
      block_count_(row_length == 0 ? 0 : geometry_.BlockCountForRows(total_rows)),
      frozen_length_(new std::atomic<uint32_t>[block_count_ == 0 ? 1 : block_count_]()),
      sequence_(block_count_ == 0 ? 1 : block_count_, 0) {}

FreezeMap::~FreezeMap() {
    const uint64_t counted = frozen_count_.load(std::memory_order_relaxed) + (failed_.load(std::memory_order_relaxed) ? 1 : 0);
    TotalFrozenBlocks().fetch_sub(counted, std::memory_order_relaxed);
}

bool FreezeMap::MarkFailed() {
    if (failed_.load(std::memory_order_relaxed)) return false;
    TotalFrozenBlocks().fetch_add(1, std::memory_order_relaxed);   // raised before the state is published, as for a frozen block
    failed_.store(true, std::memory_order_release);
    return true;
}

void FreezeMap::SetFrozen(uint64_t block, uint32_t image_length, uint64_t sequence) {
    if (block >= block_count_) return;
    if (image_length == 0) {
        SetRaw(block, sequence);
        return;
    }
    sequence_[block] = sequence;
    TotalFrozenBlocks().fetch_add(1, std::memory_order_relaxed);   // raised before the block is published frozen: the gate never undercounts
    if (frozen_length_[block].exchange(image_length, std::memory_order_acq_rel) == 0) {
        frozen_count_.fetch_add(1, std::memory_order_relaxed);
    } else {
        TotalFrozenBlocks().fetch_sub(1, std::memory_order_relaxed);
    }
}

void FreezeMap::SetRaw(uint64_t block, uint64_t sequence) {
    if (block >= block_count_) return;
    sequence_[block] = sequence;
    if (frozen_length_[block].exchange(0, std::memory_order_acq_rel) != 0) {
        frozen_count_.fetch_sub(1, std::memory_order_relaxed);
        TotalFrozenBlocks().fetch_sub(1, std::memory_order_relaxed);   // lowered only after the block is published raw
    }
}

void FreezeMap::Replace(const std::vector<Entry> &entries) {
    for (const Entry &e : entries) SetFrozen(e.block, e.image_length, e.sequence);   // new frozen blocks first, then the ones that are no longer
    size_t next = 0;
    for (uint64_t b = 0; b < block_count_; ++b) {
        if (next < entries.size() && entries[next].block == b) {
            ++next;
            continue;
        }
        SetRaw(b, 0);
    }
}

bool FreezeMap::AnyFrozenInRows(uint64_t first_row, uint64_t row_end) const {
    if (frozen_count_.load(std::memory_order_relaxed) == 0 || row_end <= first_row) return false;
    const uint64_t last = std::min(geometry_.BlockOfRow(row_end - 1), block_count_ - 1);
    for (uint64_t b = geometry_.BlockOfRow(first_row); b <= last; ++b) {
        if (frozen_length_[b].load(std::memory_order_acquire) != 0) return true;
    }
    return false;
}

bool FreezeMap::AnyFrozenInBytes(uint64_t begin, uint64_t end) const {
    const uint64_t row_length = geometry_.row_length;
    if (end <= begin || row_length == 0) return false;
    return AnyFrozenInRows(begin / row_length, end / row_length + (end % row_length != 0));   // ceil without overflow
}

uint64_t FreezeMap::NextFrozenAtOrAfter(uint64_t block, uint64_t limit) const {
    if (frozen_count_.load(std::memory_order_relaxed) == 0) return block_count_;
    for (uint64_t b = block, end = std::min(limit, block_count_); b < end; ++b) {
        if (frozen_length_[b].load(std::memory_order_acquire) != 0) return b;
    }
    return block_count_;
}

std::string FreezeMap::FrzPath(const std::string &data_path) {
    constexpr std::string_view SUFFIX = ".XSTORE";
    if (data_path.size() > SUFFIX.size() && data_path.compare(data_path.size() - SUFFIX.size(), SUFFIX.size(), SUFFIX) == 0) {
        return data_path.substr(0, data_path.size() - SUFFIX.size()) + ".frz";
    }
    return data_path + ".frz";
}

std::string FreezeMap::MarkerPath(const std::string &data_path) { return (std::filesystem::path(data_path).parent_path() / "frozen.marker").string(); }

bool FreezeMap::FrzExists(const std::string &data_path) { return std::filesystem::exists(FrzPath(data_path)); }

bool FreezeMap::Save(bool *dir_sync_failed) const {
    bool sync_failed_scratch = false;
    bool &sync_failed = dir_sync_failed != nullptr ? *dir_sync_failed : sync_failed_scratch;
    sync_failed = false;
    frz_removed_ = false;   // from here the file may exist again
    std::vector<FrzEntry> entries;
    for (uint64_t b = 0; b < block_count_; ++b) {
        const uint32_t length = frozen_length_[b].load(std::memory_order_acquire);
        if (length != 0) entries.push_back({b, sequence_[b], length, 0});
    }
    if (entries.empty()) return RemoveFrz(&sync_failed);   // nothing frozen: no file (a missing .frz means exactly that)
    // The marker first: a .frz that exists always has its marker, so a lost .frz is detectable (see OpenDatabaseDir). Reported as a directory sync
    // failure (it usually is one); the freeze and thaw call EnsureMarker() before their journal record, so for them this is a no-op.
    if (!EnsureMarker()) {
        sync_failed = true;
        return false;
    }
    const std::string path = FrzPath(data_path_);
    FrzHeader header;
    header.row_length = geometry_.row_length;
    header.parts = static_cast<uint32_t>(Geometry::PARTS);
    header.total_rows = total_rows_;
    header.count = entries.size();
    header.crc = FrzCrc(header, entries);
    const std::string tmp = path + ".tmp";
    const int fd = open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0644);
    if (fd < 0) {
        spdlog::error("[FREEZE] - Cannot create {}: {}", tmp, std::strerror(errno));
        return false;
    }
    const auto write_all = [fd](const void *data, size_t size) {
        const ssize_t written = write(fd, data, size);
        if (written == static_cast<ssize_t>(size)) return true;
        if (written >= 0) errno = EIO;   // a short write sets no errno
        return false;
    };
    bool ok = write_all(&header, sizeof header) && write_all(entries.data(), entries.size() * sizeof(FrzEntry)) && fdatasync(fd) == 0;
    int err = errno;
    close(fd);
    if (ok && rename(tmp.c_str(), path.c_str()) != 0) {
        ok = false;
        err = errno;
    }
    if (!ok) {
        unlink(tmp.c_str());
        spdlog::error("[FREEZE] - Cannot save {}: {}", path, std::strerror(err));
        return false;
    }
    if (!SyncDirectoryOf(path)) {
        spdlog::error("[FREEZE] - Cannot sync the directory of {}: {}", path, std::strerror(errno));
        sync_failed = true;
        return false;
    }
    return true;
}

bool FreezeMap::EnsureMarker() const {
    if (marker_durable_.load(std::memory_order_acquire)) return true;
    // Synced until one sync succeeded (not merely "exists"): a marker created by a call whose directory sync failed is synced again here.
    const std::string marker = MarkerPath(data_path_);
    const int marker_fd = open(marker.c_str(), O_WRONLY | O_CREAT | O_CLOEXEC, 0644);
    if (marker_fd < 0) {
        spdlog::error("[FREEZE] - Cannot create {}: {}", marker, std::strerror(errno));
        return false;
    }
    close(marker_fd);
    if (!SyncDirectoryOf(marker)) {
        spdlog::error("[FREEZE] - Cannot sync the directory of {}: {}", marker, std::strerror(errno));
        return false;
    }
    marker_durable_.store(true, std::memory_order_release);
    return true;
}

bool FreezeMap::RemoveFrz(bool *dir_sync_failed) const {
    if (dir_sync_failed != nullptr) *dir_sync_failed = false;
    const std::string path = FrzPath(data_path_);
    if (unlink(path.c_str()) != 0 && errno != ENOENT) {
        spdlog::error("[FREEZE] - Cannot remove {}: {}", path, std::strerror(errno));
        return false;
    }
    // Synced even when it was already gone: an earlier unlink whose directory sync failed may not be durable yet.
    if (!SyncDirectoryOf(path)) {
        spdlog::error("[FREEZE] - Cannot sync the directory of {}: {}", path, std::strerror(errno));
        if (dir_sync_failed != nullptr) *dir_sync_failed = true;
        return false;
    }
    frz_removed_ = true;
    return true;
}

bool FreezeMap::Load() {
    const std::string path = FrzPath(data_path_);
    const int fd = open(path.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd < 0) return errno == ENOENT;   // nothing was ever frozen here
    struct stat st {};
    FrzHeader header;
    std::vector<FrzEntry> entries;
    // Untrusted bytes: the entry count is bounded by the map's block count and must match the file size exactly before anything is allocated
    // (count * 24 alone can wrap to a plausible size).
    bool ok = fstat(fd, &st) == 0 && st.st_size >= static_cast<off_t>(sizeof header) &&
              pread(fd, &header, sizeof header, 0) == static_cast<ssize_t>(sizeof header) && header.magic == FRZ_MAGIC && header.version == FRZ_VERSION &&
              header.row_length == geometry_.row_length && header.parts == Geometry::PARTS &&
              header.total_rows <= total_rows_ &&   // a file that grew since the save is fine (the frozen blocks lie inside the old size, the tail is raw); a smaller one was truncated

              header.count <= block_count_ && (static_cast<uint64_t>(st.st_size) - sizeof header) % sizeof(FrzEntry) == 0 &&
              header.count == (static_cast<uint64_t>(st.st_size) - sizeof header) / sizeof(FrzEntry);
    if (ok) {
        entries.resize(header.count);
        const size_t entry_bytes = entries.size() * sizeof(FrzEntry);
        ok = entry_bytes == 0 || pread(fd, entries.data(), entry_bytes, sizeof header) == static_cast<ssize_t>(entry_bytes);
    }
    close(fd);
    if (ok) ok = FrzCrc(header, entries) == header.crc;
    std::vector<Entry> state;
    if (ok) state.reserve(entries.size());
    for (size_t i = 0; ok && i < entries.size(); ++i) {
        const FrzEntry &e = entries[i];
        ok = e.block < block_count_ && (i == 0 || e.block > entries[i - 1].block) && geometry_.Freezable(e.block, total_rows_) &&
             ImageFits(geometry_, e.block, e.image_length);
        if (ok) state.push_back({e.block, e.sequence, e.image_length});
    }
    if (!ok) {
        spdlog::error("[FREEZE] - {} is damaged or belongs to another layout; the freeze map is rebuilt from the blocks", path);
        return false;
    }
    Replace(state);
    return true;
}

bool FreezeMap::RebuildFromBlocks(int fd) {
    std::vector<Entry> state;
    for (uint64_t b = 0; b < block_count_; ++b) {
        // A year file is sparse: jump to the next block that holds data (SEEK_DATA) instead of reading the first bytes of every hole.
        const off_t data = lseek(fd, static_cast<off_t>(geometry_.ByteOffset(b)), SEEK_DATA);
        if (data >= 0) b = std::max(b, geometry_.BlockOfRow(static_cast<uint64_t>(data) / geometry_.row_length));
        else if (errno == ENXIO) break;
        if (b >= block_count_) break;
        if (!geometry_.Freezable(b, total_rows_)) continue;
        BlockHeader header;
        const ssize_t got = pread(fd, &header, sizeof header, static_cast<off_t>(geometry_.ByteOffset(b)));
        if (got < 0) {
            spdlog::error("[FREEZE] - Cannot read block {} of {}: {}", b, data_path_, std::strerror(errno));
            return false;   // the map is left as it was
        }
        if (got < static_cast<ssize_t>(sizeof header) || header.magic != BLOCK_MAGIC) continue;
        if (!PlausibleHeader(geometry_, b, header)) {
            // A raw block never starts with the magic, so this is a damaged image: registered frozen over the whole block so its bytes are never taken
            // for rows. The decoder reports it corrupt (rows read absent, a thaw fails, writes are refused), unless only the row count is wrong (the
            // decoder does not check it: the image then decodes normally). A torn freeze is redone by the journal recovery that follows.
            spdlog::error("[FREEZE] - Block {} of {} starts with the frozen magic but its header is impossible (version {}, codec {}, flags {}, raw {}, rows {}, "
                          "compressed {}); it is treated as a damaged frozen block", b, data_path_, header.version, header.codec, header.flags,
                          header.raw_length, header.row_count, header.compressed_length);
            state.push_back({b, 0, static_cast<uint32_t>(geometry_.ByteLength(b))});
            continue;
        }
        state.push_back({b, header.sequence, static_cast<uint32_t>(BLOCK_HEADER_BYTES + header.compressed_length)});
    }
    Replace(state);
    return true;
}

FreezeRegistry &FreezeRegistry::Instance() {
    // Heap-allocated and leaked: first built after StartWalWriters registered its atexit hook, so a plain function-local static would be destroyed
    // before the hook joins the writers (an exit without XStore::Shutdown()) -- ~FreezeMap lowers the gate and a writer still applying would write raw
    // rows into an image.
    static FreezeRegistry &registry = *new FreezeRegistry();
    return registry;
}

std::shared_ptr<FreezeMap> FreezeRegistry::Find(const std::string &data_path) const {
    std::shared_lock lock(mutex_);
    const auto it = maps_.find(data_path);
    return it == maps_.end() ? nullptr : it->second;
}

std::shared_ptr<FreezeMap> FreezeRegistry::GetOrCreate(const std::string &data_path, uint16_t row_length, uint64_t total_rows) {
    std::unique_lock lock(mutex_);
    auto &slot = maps_[data_path];
    if (!slot) {
        slot = std::make_shared<FreezeMap>(data_path, row_length, total_rows);
        return slot;
    }
    if (slot->geometry().row_length == row_length && slot->total_rows() == total_rows) return slot;
    // Another layout. A map that holds frozen blocks is never replaced: dropping it would make those blocks read as raw (their rows as damaged). A year
    // file's size and row length do not change while it has frozen blocks, so that mismatch is a caller bug. A map whose op_mutex is held may be about
    // to freeze a block: keep it too. try_lock only, never wait: freezers hold op_mutex under a range lock, and readers take the registry under one.
    std::unique_lock op(slot->op_mutex(), std::try_to_lock);
    // A map with pending thaws is kept like one with frozen blocks: its journal records belong to this layout and the checkpointer settles them soon.
    if (!op.owns_lock() || slot->FrozenCount() != 0 || slot->failed() || slot->PendingThaws() != 0) {   // a failed map is kept too: it is what refuses the file's writers
        if (slot->FrozenCount() != 0) spdlog::error("[FREEZE] - {} has frozen blocks but is now asked for with another layout; the existing map is kept", data_path);
        return slot;
    }
    slot->retired_.store(true, std::memory_order_release);
    op.unlock();
    slot = std::make_shared<FreezeMap>(data_path, row_length, total_rows);
    return slot;
}

void FreezeRegistry::Retire(const std::vector<std::shared_ptr<FreezeMap>> &maps) {
    for (const auto &map : maps) {
        std::lock_guard op(map->op_mutex_);   // an in-flight operation on the file finishes first
        map->retired_.store(true, std::memory_order_release);
    }
}

void FreezeRegistry::Drop(const std::string &data_path) {
    std::vector<std::shared_ptr<FreezeMap>> removed;
    {
        std::unique_lock lock(mutex_);
        const auto it = maps_.find(data_path);
        if (it == maps_.end() || it->second->kept()) return;
        removed.push_back(std::move(it->second));
        maps_.erase(it);
    }
    Retire(removed);   // without the registry lock: op_mutex holders never wait for it, but readers under range locks do
}

void FreezeRegistry::RetirePrefix(const std::string &path_prefix) {
    std::vector<std::shared_ptr<FreezeMap>> maps;
    {
        std::shared_lock lock(mutex_);
        for (const auto &[path, map] : maps_) {
            if (path.starts_with(path_prefix)) maps.push_back(map);
        }
    }
    Retire(maps);   // without the registry lock, as in Drop
}

size_t FreezeRegistry::DropPrefix(const std::string &path_prefix, bool keep_frozen) {
    std::vector<std::shared_ptr<FreezeMap>> removed;
    size_t kept = 0;
    {
        std::unique_lock lock(mutex_);
        for (auto it = maps_.begin(); it != maps_.end();) {
            if (!it->first.starts_with(path_prefix)) {
                ++it;
                continue;
            }
            FreezeMap &map = *it->second;
            if (keep_frozen) KeepIfImages(map);
            if (map.kept()) {
                ++kept;
                ++it;
            } else {
                removed.push_back(std::move(it->second));
                it = maps_.erase(it);
            }
        }
    }
    Retire(removed);
    return kept;
}

void FreezeRegistry::KeepIfImages(FreezeMap &map) noexcept {
    if (map.FrozenCount() == 0 && !map.failed()) return;
    map.kept_.store(true, std::memory_order_release);
    any_kept_.store(true, std::memory_order_relaxed);
}

void FreezeRegistry::KeepPrefix(const std::string &path_prefix) noexcept {
    std::unique_lock lock(mutex_);
    for (const auto &[path, map] : maps_) {
        if (path.starts_with(path_prefix)) KeepIfImages(*map);
    }
}

void FreezeRegistry::PendingThawPaths(std::vector<std::string> &out) const {
    std::shared_lock lock(mutex_);
    for (const auto &[path, map] : maps_) {
        if (map->PendingThaws() != 0 && !map->retired() && !map->failed()) out.push_back(path);
    }
}

void FreezeRegistry::SaveRemovedFrz() {
    std::vector<std::shared_ptr<FreezeMap>> maps;
    {
        std::shared_lock lock(mutex_);
        maps.reserve(maps_.size());
        for (const auto &[path, map] : maps_) maps.push_back(map);
    }
    for (const auto &map : maps) {   // without the registry lock, as in Drop
        std::lock_guard op(map->op_mutex_);
        // No writers are left at shutdown, so marking the map is enough: a late thaw must not remove this file and trust another.
        if (!map->SaveIfRemoved()) map->MarkFailed();
    }
}

bool FreezeMap::SaveIfRemoved() {
    if (!frz_removed_ || FrozenCount() == 0 || failed() || retired() || kept()) return true;
    bool dir_sync_failed = false;
    if (Save(&dir_sync_failed)) return true;
    spdlog::warn("[FREEZE] - Could not save the freeze map of {}; the next start rebuilds it from the blocks", data_path_);
    return !dir_sync_failed;   // the sticky rule of XStore_WalCheckpoint.h
}

void FreezeRegistry::Clear() {
    std::vector<std::shared_ptr<FreezeMap>> removed;
    {
        std::unique_lock lock(mutex_);
        for (auto &[path, map] : maps_) removed.push_back(std::move(map));
        maps_.clear();
        any_kept_.store(false, std::memory_order_relaxed);
    }
    Retire(removed);
}

bool YearBlocked(const std::string &data_path) {
    const auto map = FreezeRegistry::Instance().Find(data_path);
    if (!map || !map->kept()) return false;
    struct stat st {};
    return stat(data_path.c_str(), &st) != 0 && errno == ENOENT;
}

}  // namespace xstore::frozen
