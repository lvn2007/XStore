#pragma once
#include <sys/mman.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <memory>
#include <exception>
#include <filesystem>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "include/DataStructs/FileRangeLock.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_PreadPool.h"
#include "include/XStore/XStore_Tunables.h"
#include "include/XStore/XStore_ZoneMap.h"

// How a range scan (aggregates, RangeQuery, FindByValue, FindByPattern) holds its READ range lock. A WRITE on an overlapping
// range (the WAL apply of an insert) waits for every READ on it, so a scan that holds its whole range for its whole run holds
// off the inserts into that range for as long as it runs (Tech Reference 11; measured in
// XStoreTunables::SCAN_READ_LOCK_CHUNK_BYTES' comment). ScanUnderReadLock takes the lock one chunk at a time instead. The price:
// a scan that spans a multi-row record may see it applied in one chunk and not yet in the next (each row stays consistent).
namespace xstore::scanlock {

struct Config {
    uint64_t chunk_bytes = XStoreTunables::SCAN_READ_LOCK_CHUNK_BYTES;   // 0 = the whole range under one lock
    // Aggregates only (WalkYearSpanParallel): a year segment is cut into pieces of piece_bytes that run parallel_threads at a time
    // on the shared XStorePreadPool, partial results merged in piece order.
    // parallel_threads: 1 = off (one piece after the other), N >= 2 = N pieces at a time, 0 = adaptive (the default): before each
    // wave the number of threads is the machine's idle cores less adaptive_headroom, between 1 and adaptive_max (ThreadsFor). Idle
    // cores come from /proc/stat, so the scan's own threads, other scans and the inserts' own work all count as load.
    // adaptive_max defaults to half the hardware threads: a year-wide scan then leaves the other half to the inserts and the readers.
    uint32_t parallel_threads = 0;
    uint32_t adaptive_max = std::max(1u, std::thread::hardware_concurrency() / 2);
    uint32_t adaptive_headroom = 2;
    uint64_t piece_bytes = uint64_t{64} << 20;
    // Row-emitting scans (ScanRegionOrdered): the pieces are smaller, because each in-flight piece holds its output until it is
    // sent in order (the same number of threads). 2 MiB, not 8: a scan of fewer than two pieces runs sequentially, and at 8 MiB the
    // cost per timestamp of a FindByValue window rose from 7.5 us (2.9k rows of 1.4 KB, one piece) to 8.9 us (8k rows, two unequal
    // pieces) before falling to 1.7 us (187k); at 2 MiB it falls steadily (6.5 us at 2.9k, 3.6 at 12k, 1.0 at 187k), inserts next to
    // scans lose less and the memory held by the in-flight pieces is a quarter (Technical Reference, section 8.1).
    uint64_t ordered_piece_bytes = uint64_t{2} << 20;
};

namespace detail {
inline std::mutex &ConfigMutex() { static std::mutex m; return m; }
inline Config &Stored() { static Config c; return c; }
inline Config FromEnv() {
    Config c;
    if (const char *env = std::getenv("XSTORE_SCAN_LOCK_CHUNK_MB")) c.chunk_bytes = std::strtoull(env, nullptr, 10) << 20;
    if (const char *env = std::getenv("XSTORE_SCAN_PARALLEL_THREADS")) {
        c.parallel_threads = std::strcmp(env, "adaptive") == 0 ? 0 : static_cast<uint32_t>(std::max<unsigned long>(1, std::strtoul(env, nullptr, 10)));
    }
    if (const char *env = std::getenv("XSTORE_SCAN_ADAPTIVE_MAX")) c.adaptive_max = static_cast<uint32_t>(std::max<unsigned long>(1, std::strtoul(env, nullptr, 10)));
    if (const char *env = std::getenv("XSTORE_SCAN_ADAPTIVE_HEADROOM")) c.adaptive_headroom = static_cast<uint32_t>(std::strtoul(env, nullptr, 10));
    if (const char *env = std::getenv("XSTORE_SCAN_ORDERED_PIECE_MB")) c.ordered_piece_bytes = std::max<uint64_t>(1, std::strtoull(env, nullptr, 10)) << 20;
    if (const char *env = std::getenv("XSTORE_SCAN_PIECE_MB")) c.piece_bytes = std::max<uint64_t>(1, std::strtoull(env, nullptr, 10)) << 20;
    return c;
}
inline std::function<void(uint64_t)> &Hook() { static std::function<void(uint64_t)> h; return h; }
inline std::atomic<uint64_t> &Relaunches() { static std::atomic<uint64_t> n{0}; return n; }
inline std::atomic<uint64_t> &AdvisedBytes() { static std::atomic<uint64_t> n{0}; return n; }
inline std::atomic<bool> &EagerRows() { static std::atomic<bool> on{false}; return on; }
inline std::atomic<bool> &PoisonRows() { static std::atomic<bool> on{false}; return on; }
}  // namespace detail

// How many times a parallel row-emitting scan had to start new producers after all had retired (tests).
inline uint64_t ProducerRelaunchesForTests() { return detail::Relaunches().load(); }
// Bytes passed to madvise(WILLNEED) by scans since the process started (tests).
inline uint64_t AdvisedBytesForTests() { return detail::AdvisedBytes().load(std::memory_order_relaxed); }
// Tests: every chunk's rows are all requested before the body runs, as a scan did before the lazy handle. The reference side of the lazy-against-eager tests.
inline void SetEagerRowsForTests(bool on) { detail::EagerRows().store(on, std::memory_order_relaxed); }
// Tests: before the first request of a chunk that needs a decoded copy, the copy's buffer is filled with 0xA5, so a kernel that reads rows it did not
// ask for reads garbage (otherwise whatever was in memory, or the previous chunk's rows: a silently wrong answer, which ASan does not see).
inline void SetPoisonUnrequestedRowsForTests(bool on) { detail::PoisonRows().store(on, std::memory_order_relaxed); }

inline Config Get() {
    static const bool initialised = (detail::Stored() = detail::FromEnv(), true);
    (void)initialised;
    std::lock_guard<std::mutex> lock(detail::ConfigMutex());
    return detail::Stored();
}
inline void Set(const Config &config) {
    (void)Get();   // the env default must not overwrite this later
    std::lock_guard<std::mutex> lock(detail::ConfigMutex());
    detail::Stored() = config;
}
// The adaptive number of threads for a machine with `cores` logical CPUs of which `busy_fraction` are busy: the idle cores less `headroom`,
// between 1 and `max_threads`.
inline uint32_t ThreadsFor(double busy_fraction, unsigned cores, unsigned headroom, unsigned max_threads) {
    const double busy = std::min(1.0, std::max(0.0, busy_fraction));
    const long idle_cores = static_cast<long>(static_cast<double>(cores) * (1.0 - busy));
    const long threads = idle_cores - static_cast<long>(headroom);
    return static_cast<uint32_t>(std::max<long>(1, std::min<long>(threads, static_cast<long>(max_threads))));
}

// Whole-machine busy fraction (user + nice + system + irq + softirq + steal over all, iowait counts as idle) over the last
// 250 ms or more, from /proc/stat; 0 until a second sample. One mutex hold per call.
inline double BusyFraction() {
    static std::mutex mutex;
    static std::chrono::steady_clock::time_point last_time{};
    static uint64_t last_busy = 0, last_total = 0;
    static double fraction = 0.0;
    std::lock_guard<std::mutex> lock(mutex);
    const auto now = std::chrono::steady_clock::now();
    if (now - last_time < std::chrono::milliseconds(250)) return fraction;
    std::ifstream stat("/proc/stat");
    std::string cpu;
    uint64_t user = 0, nice = 0, system = 0, idle = 0, iowait = 0, irq = 0, softirq = 0, steal = 0;
    if (stat >> cpu >> user >> nice >> system >> idle >> iowait >> irq >> softirq >> steal) {
        const uint64_t busy = user + nice + system + irq + softirq + steal;
        const uint64_t total = busy + idle + iowait;
        if (last_time != std::chrono::steady_clock::time_point{} && total > last_total) {
            fraction = static_cast<double>(busy - last_busy) / static_cast<double>(total - last_total);
        }
        last_busy = busy;
        last_total = total;
        last_time = now;
    }
    return fraction;
}

// The number of pieces to run at a time for the next wave.
inline uint32_t EffectiveThreads(const Config &config) {
    if (config.parallel_threads != 0) return config.parallel_threads;
    return ThreadsFor(BusyFraction(), std::max(1u, std::thread::hardware_concurrency()), config.adaptive_headroom, config.adaptive_max);
}

// Called with the chunk number after each chunk, with no lock held (tests: a writer asks for a range mid-scan).
inline void SetChunkHookForTests(std::function<void(uint64_t)> hook) {
    std::lock_guard<std::mutex> lock(detail::ConfigMutex());
    detail::Hook() = std::move(hook);
}
inline std::function<void(uint64_t)> ChunkHook() {
    std::lock_guard<std::mutex> lock(detail::ConfigMutex());
    return detail::Hook();
}

struct ByteRange {
    uint64_t begin;
    uint64_t length;
};

// The pages of the file that hold a frozen block's image: from the page of the block's first byte through the page of the image's last byte (the
// same rounding as the freeze, which leaves that last page and punches the pages behind it). A page shared with a neighbour block is included.
[[nodiscard]] constexpr ByteRange ImagePageRange(uint64_t block_offset, uint64_t image_length, uint64_t page_size) {
    const uint64_t begin = block_offset / page_size * page_size;
    if (image_length == 0) return {begin, 0};
    return {begin, (block_offset + image_length + page_size - 1) / page_size * page_size - begin};
}

// Calls advise(begin, length) for the byte ranges a scan of the chunk [offset, offset + length) is going to read. A frozen block is advised by its
// image pages only: the freeze punched the pages behind the image, and a WILLNEED over a hole faults in zero pages that nothing reads (cold Sum
// over category-codes data: 701 -> 358 ms). A raw block, and every chunk of a file with no frozen block, keep their whole range, merged into
// one call per run. The decode reads the whole image, so a frozen block the chunk only overlaps is advised whole too. Only a hint, asked under the
// chunk's READ lock (which keeps a freeze or thaw of any block it overlaps out); a stale answer would advise too little or too much, nothing else.
// A failed map, or one of another row length, reads whole ranges.
template <typename Advise>
void ForEachAdviseRange(const frozen::FreezeMap *map, uint64_t offset, uint64_t length, uint16_t row_length, uint64_t page_size, Advise &&advise) {
    if (length == 0) return;
    if (map == nullptr || map->failed() || map->FrozenCount() == 0 || map->geometry().row_length != row_length) {
        advise(offset, length);
        return;
    }
    const frozen::Geometry &g = map->geometry();
    const uint64_t end = offset + length;
    const uint64_t last_block = g.BlockOfRow((end - 1) / row_length);
    uint64_t raw_begin = offset;   // the start of the raw run not advised yet
    for (uint64_t block = g.BlockOfRow(offset / row_length); (block = map->NextFrozenAtOrAfter(block, last_block + 1)) < map->block_count(); ++block) {
        const uint64_t block_begin = g.ByteOffset(block);
        if (block_begin > raw_begin) advise(raw_begin, block_begin - raw_begin);
        const ByteRange image = ImagePageRange(block_begin, std::min<uint64_t>(map->FrozenLength(block), g.ByteLength(block)), page_size);
        if (image.length != 0) advise(image.begin, image.length);
        raw_begin = std::max(raw_begin, block_begin + g.ByteLength(block));
    }
    if (raw_begin < end) advise(raw_begin, end - raw_begin);
}

// The copy a scan decodes frozen rows into. Not zero-filled: only the rows a kernel asked for are readable (see ChunkRows), and zeroing 4 MiB per
// scan was 10-17 % of a frozen aggregate's CPU. Reserve may move the bytes: it is called before any pointer into them is handed out for a chunk.
class DecodeBuffer {
public:
    [[nodiscard]] char *Reserve(size_t bytes) {
        if (size_ < bytes) {
            data_ = std::make_unique_for_overwrite<char[]>(bytes);
            size_ = bytes;
        }
        return data_.get();
    }

private:
    std::unique_ptr<char[]> data_;
    size_t size_ = 0;
};

// The rows of one scan chunk [offset, offset + rows * row_length) of the year file mapped at `mapped_base`, built and used only inside the chunk's READ
// lock. Rows(first, count) (counted from the chunk's first row) advises that range and returns a pointer to its rows, valid until the body returns: a
// pointer into the mapping, or, when a frozen block (or a failed file) lies in the range, a decoded copy at the range's own offset of `decoded`, the
// scan's buffer. The buffer is sized for the whole chunk at the chunk's first copy, so a pointer handed out earlier stays valid. A kernel that prunes by
// the zone map asks only for the blocks it scans; a block it never asks for is neither advised nor decoded. Rows not asked for are NOT readable in a
// decoded chunk (whatever was in memory, or the previous chunk's rows): see SetPoisonUnrequestedRowsForTests.
// The layout refusal (F6) is made here, at the chunk, whether or not the body asks for rows: a scan that cannot read its rows throws.
// The year row of a decoded range comes from the byte offset itself (M2), never from the caller's first_row_in_year, so the two cannot disagree.
// ponytail: a repeated request decodes again (into the same bytes); no kernel asks twice. Add a decoded-bit per zone-map block if one ever does.
class ChunkRows {
public:
    ChunkRows(const std::string &file_path, void *mapped_base, uint64_t offset, uint64_t rows, uint16_t row_length, DecodeBuffer &decoded)
        : mapped_(static_cast<char *>(mapped_base)), offset_(offset), rows_(rows), row_length_(row_length), decoded_(decoded),
          map_(frozen::MapFor(file_path)) {
        if (map_ && (map_->failed() || map_->FrozenCount() != 0) && !frozen::LayoutMatches(*map_, row_length)) {   // logs the full path; what() has the name only
            throw std::runtime_error("scan refused: the freeze map of " + std::filesystem::path(file_path).filename().string() + " has another row length");
        }
    }
    ChunkRows(const ChunkRows &) = delete;
    ChunkRows &operator=(const ChunkRows &) = delete;

    [[nodiscard]] uint64_t RowCount() const { return rows_; }

    // Whether a request for these rows would be a decoded copy (a frozen block in it, or a failed file).
    [[nodiscard]] bool AnyFrozen(uint64_t first, uint64_t count) const {
        if (!map_ || (!map_->failed() && map_->FrozenCount() == 0)) return false;
        const uint64_t year_row = offset_ / row_length_ + first;
        return map_->failed() || map_->AnyFrozenInRows(year_row, year_row + count);
    }

    // With `want`, only those bytes of each row and the row header are readable: numbers and inline strings, not a string kept in the row's tail.
    [[nodiscard]] const char *Rows(uint64_t first, uint64_t count, const frozen::CellBytes *want = nullptr) {
        const uint64_t byte_offset = offset_ + first * row_length_;
        if (count == 0) return mapped_ + byte_offset;
        ForEachAdviseRange(map_.get(), byte_offset, count * row_length_, row_length_, PageSize(),
                           [&](uint64_t begin, uint64_t length) { Advise(begin, length); });
        if (!AnyFrozen(first, count)) return mapped_ + byte_offset;
        const size_t chunk_bytes = static_cast<size_t>(rows_ * row_length_);
        char *base = decoded_.Reserve(chunk_bytes);   // before any pointer into it is handed out for this chunk
        if (!copy_started_) {
            copy_started_ = true;
            if (detail::PoisonRows().load(std::memory_order_relaxed)) std::memset(base, 0xA5, chunk_bytes);
        }
        char *dst = base + first * row_length_;
        (void)frozen::MaterializeRowsInto(*map_, mapped_, offset_ / row_length_ + first, count, dst, want,
                                          detail::PoisonRows().load(std::memory_order_relaxed));
        return dst;
    }

    [[nodiscard]] const char *All() { return Rows(0, rows_); }

private:
    static uint64_t PageSize() {
        static const uint64_t page = static_cast<uint64_t>(sysconf(_SC_PAGE_SIZE));
        return page;
    }

    void Advise(uint64_t offset, uint64_t length) const {
        detail::AdvisedBytes().fetch_add(length, std::memory_order_relaxed);
        char *span_start = mapped_ + offset;
        const uintptr_t aligned_addr = reinterpret_cast<uintptr_t>(span_start) & ~static_cast<uintptr_t>(PageSize() - 1);
        const size_t align_slop = reinterpret_cast<uintptr_t>(span_start) - aligned_addr;
        madvise(reinterpret_cast<void *>(aligned_addr), length + align_slop, MADV_WILLNEED);
    }

    char *mapped_;
    uint64_t offset_;
    uint64_t rows_;
    uint16_t row_length_;
    DecodeBuffer &decoded_;
    std::shared_ptr<frozen::FreezeMap> map_;
    bool copy_started_ = false;
};

namespace detail {
// body(ChunkRows &, rows, row_offset) when the body takes the handle, else body(const char *, ...) with every row of the chunk.
template <typename Body>
bool CallBody(Body &body, ChunkRows &chunk, unsigned long long rows, unsigned long long row_offset) {
    if (EagerRows().load(std::memory_order_relaxed)) (void)chunk.All();
    if constexpr (std::is_invocable_v<Body &, ChunkRows &, unsigned long long, unsigned long long>) {
        return body(chunk, rows, row_offset);
    } else {
        return body(chunk.All(), rows, row_offset);
    }
}
}  // namespace detail

// Runs body(rows, rows_count, row_offset) over the `region_length` bytes at `first_offset` of the mapped year file, each call
// under a READ lock on its chunk only. row_offset is the first row of the call counted from the start of the region; the
// calls are in order and together cover the region once. body returns false to stop the scan. after() runs after each
// chunk's lock is released: the place to send output the chunk produced (a slow client must not hold a lock).
// first_row_in_year places the chunk boundaries on multiples of the chunk's rows, which are whole zone-map blocks, so a
// block-pruning kernel still sees whole blocks.
// The body takes a ChunkRows handle (rows asked for on demand, see above) or, as before, a `const char *` rows_base with every row of the chunk, valid
// only during the body call (a chunk that overlaps a frozen block is a decoded copy, reused by the next chunk).
// Cold-block compression: the handle is built INSIDE the chunk's READ lock, for every chunk: a freeze takes the WRITE lock of the whole block, so under
// the lock a block's state cannot change, while a lookup made before the lock could miss a freeze that starts mid-scan (xstore::frozen::MapFor is
// null, one relaxed load, unless some block in the process is frozen).
template <typename Body, typename After>
void ScanUnderReadLock(const std::string &file_path, void *mapped_base, unsigned long long first_offset,
                       unsigned long long region_length, uint16_t row_length, unsigned long long first_row_in_year,
                       Body &&body, After &&after) {
    // `decoded` belongs to this scan, not to the thread: nothing is kept after the scan, and a body that scans again on this thread cannot overwrite
    // the rows it is reading. It allocates only when a chunk is asked for rows that hold a frozen block.
    DecodeBuffer decoded;
    uint64_t chunk_bytes = Get().chunk_bytes;
    const unsigned long long rows_total = region_length / row_length;

    if (chunk_bytes == 0) {
        bool done = false;
        {
            FileRangeLockGuard guard(file_path, first_offset, region_length, FileRangeLock::LockType::READ);
            ChunkRows chunk(file_path, mapped_base, first_offset, rows_total, row_length, decoded);
            if (!chunk.AnyFrozen(0, rows_total)) {
                // The body asks for what it scans and each request is advised on its own: no up-front madvise of the whole segment.
                detail::CallBody(body, chunk, rows_total, 0);
                done = true;
            }
        }
        if (done) {
            after();
            return;
        }
        // Something in the region is frozen: its decoded copy must stay bounded, so the region is read in slices (the calls are in order and cover
        // the region once, which every kernel already supports).
        chunk_bytes = XStoreTunables::FREEZE_SCAN_SLICE_BYTES;
    }

    const unsigned long long rows_per_block = RowsPerBlock(row_length);
    unsigned long long chunk_rows = std::max<unsigned long long>(1, chunk_bytes / row_length);
    chunk_rows = ((chunk_rows + rows_per_block - 1) / rows_per_block) * rows_per_block;
    const std::function<void(uint64_t)> hook = ChunkHook();
    uint64_t chunk_number = 0;
    for (unsigned long long row = 0; row < rows_total; ++chunk_number) {
        // The chunk ends at the next multiple of chunk_rows of the year's row numbers (or the end of the region).
        const unsigned long long end = std::min(rows_total, row + (chunk_rows - (first_row_in_year + row) % chunk_rows));
        const unsigned long long offset = first_offset + row * row_length;
        const unsigned long long length = (end - row) * row_length;
        bool more = true;
        {
            FileRangeLockGuard guard(file_path, offset, length, FileRangeLock::LockType::READ);
            ChunkRows chunk(file_path, mapped_base, offset, end - row, row_length, decoded);
            more = detail::CallBody(body, chunk, end - row, row);
        }
        after();
        if (hook) hook(chunk_number);
        if (!more) return;
        row = end;
    }
}

// A row-emitting scan (FindByValue, FindByPattern; RangeQuery stays sequential: its time is not in the scan) in parallel with its output in order: the region is cut into pieces
// of ordered_piece_bytes (whole zone-map blocks), parallel_threads pieces at a time are produced on the shared XStorePreadPool, and
// after each wave the calling thread consume()s the pieces' outputs in order, with no lock held. produce(rows_base, rows,
// row_offset, out) (rows_base may be a ChunkRows & in its place) runs under a READ lock on its chunk (see ScanUnderReadLock) and appends the chunk's output to out; consume(out)
// returns false to stop. Returns `ran` false, having done nothing, when this scan should not run parallel (one thread, or fewer than two
// pieces): the caller then runs its sequential path. rows_consumed tells where a stopped scan ended (see OrderedScan).
// What ScanRegionOrdered did: `ran` is false when it did nothing (the caller runs its sequential path); otherwise rows_consumed is how many rows of
// the region, counted from its start, the consumer has taken (whole pieces): when it stopped the scan (returned false), the scan is to continue from there.
struct OrderedScan {
    bool ran = false;
    unsigned long long rows_consumed = 0;
    explicit operator bool() const { return ran; }
};

template <typename ProduceChunk, typename ConsumePiece>
OrderedScan ScanRegionOrdered(const std::string &file_path, void *mapped_base, unsigned long long first_offset,
                       unsigned long long region_length, uint16_t row_length, unsigned long long first_row_in_year,
                       ProduceChunk &&produce, ConsumePiece &&consume) {
    const Config config = Get();
    if (config.parallel_threads == 1) return {};
    const unsigned long long rows_total = region_length / row_length;
    const unsigned long long rows_per_block = RowsPerBlock(row_length);
    unsigned long long piece_rows = std::max<unsigned long long>(1, config.ordered_piece_bytes / row_length);
    piece_rows = ((piece_rows + rows_per_block - 1) / rows_per_block) * rows_per_block;
    struct Piece { unsigned long long row; unsigned long long end; };
    std::vector<Piece> pieces;
    for (unsigned long long row = 0; row < rows_total;) {
        const unsigned long long end = std::min(rows_total, row + (piece_rows - (first_row_in_year + row) % piece_rows));
        pieces.push_back({row, end});
        row = end;
    }
    if (pieces.size() < 2) return {};
    const size_t team = std::min<size_t>(pieces.size(), EffectiveThreads(config));
    if (team <= 1) return {};

    // A pipeline, not waves: `team` producers pull pieces one after the other without waiting for each other (a barrier every
    // few milliseconds left the pool threads idle at the CPU's lowest frequency half the time, and was SLOWER than one thread at
    // two threads), into a window of 2 * team slots; the calling thread consumes the slots in order while the producers go on.
    // A producer that finds no room for 100 ms retires (a slow consumer must not park the shared pool); the consumer starts
    // new ones when all have retired. Adaptive: a producer whose rank is over the current number of threads retires too.
    using namespace std::chrono_literals;
    const size_t window = 2 * team;
    struct Slot { std::string out; bool ready = false; };
    std::vector<Slot> slots(window);
    std::mutex mutex;
    std::condition_variable ready_cv, space_cv;
    size_t next_piece = 0, consumed = 0, active_producers = 0;
    bool stop = false;
    // The first exception of a producer, the helper or the consumer (under `mutex`). A producer that throws (a decode buffer that cannot be allocated,
    // say) stops the scan instead of reaching the top of a pool thread; the waiting consumer sees it, everything is joined, then it is rethrown here.
    std::exception_ptr error;
    const auto fail = [&](std::exception_ptr e) {
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (!error) error = std::move(e);
            stop = true;
        }
        ready_cv.notify_all();
        space_cv.notify_all();
    };

    const auto produce_piece = [&](size_t i) {
        const Piece &piece = pieces[i];
        Slot &slot = slots[i % window];
        slot.out.clear();
        ScanUnderReadLock(
            file_path, mapped_base, first_offset + piece.row * row_length, (piece.end - piece.row) * row_length, row_length,
            first_row_in_year + piece.row,
            [&](ChunkRows &chunk, unsigned long long rows, unsigned long long row_offset) {
                if constexpr (std::is_invocable_v<ProduceChunk &, ChunkRows &, unsigned long long, unsigned long long, std::string &>) {
                    produce(chunk, rows, piece.row + row_offset, slot.out);
                } else {
                    produce(chunk.All(), rows, piece.row + row_offset, slot.out);
                }
                return true;
            },
            [] {});
    };
    const auto producer = [&](size_t rank) {
        try {
            for (;;) {
                if (config.parallel_threads == 0 && rank > 0 && rank >= EffectiveThreads(config)) break;
                size_t i;
                {
                    std::unique_lock<std::mutex> lock(mutex);
                    if (!space_cv.wait_for(lock, 100ms, [&] { return stop || next_piece >= pieces.size() || next_piece < consumed + window; })) break;
                    if (stop || next_piece >= pieces.size()) break;
                    i = next_piece++;   // claimed and checked for room under one hold: a claimed piece is always produced
                }
                produce_piece(i);
                {
                    std::lock_guard<std::mutex> lock(mutex);
                    slots[i % window].ready = true;
                }
                ready_cv.notify_all();
            }
        } catch (...) {
            fail(std::current_exception());
        }
        {
            std::lock_guard<std::mutex> lock(mutex);
            --active_producers;
        }
        ready_cv.notify_all();
    };
    std::thread helper;   // the ParallelFor that runs the producers (it blocks, and the calling thread consumes meanwhile)
    const auto launch = [&] {
        if (helper.joinable()) helper.join();
        {
            std::lock_guard<std::mutex> lock(mutex);
            active_producers = team;
        }
        helper = std::thread([&] {
            try {
                XStorePreadPool::ParallelFor(team, producer);
            } catch (...) {
                // Only the pool itself can throw here (the producers catch their own): no producer of this launch runs any more.
                fail(std::current_exception());
                std::lock_guard<std::mutex> lock(mutex);
                active_producers = 0;
            }
            ready_cv.notify_all();
        });
    };
    bool more = true;
    unsigned long long rows_consumed = 0;
    try {
        launch();
        for (size_t i = 0; i < pieces.size() && more; ++i) {
            Slot &slot = slots[i % window];
            std::unique_lock<std::mutex> lock(mutex);
            while (!slot.ready && !error) {
                if (ready_cv.wait_for(lock, 50ms, [&] { return slot.ready || error != nullptr; })) break;
                if (active_producers == 0 && next_piece < pieces.size()) {
                    lock.unlock();
                    detail::Relaunches().fetch_add(1);
                    launch();
                    lock.lock();
                }
            }
            if (error) break;
            lock.unlock();
            more = consume(slot.out);
            rows_consumed = pieces[i].end;
            lock.lock();
            slot.ready = false;
            consumed = i + 1;
            lock.unlock();
            space_cv.notify_all();
        }
    } catch (...) {
        fail(std::current_exception());   // the consumer (or a launch) threw: the producers stop, and are joined below before it is rethrown
    }
    {
        std::lock_guard<std::mutex> lock(mutex);
        stop = true;
    }
    space_cv.notify_all();
    if (helper.joinable()) helper.join();
    if (error) std::rethrow_exception(error);
    return {true, rows_consumed};
}

}  // namespace xstore::scanlock
