#include "include/XStore/XStore_ReplyLimit.h"
#include "include/XStore/XStore_Internal.h"
#include "include/XStore/XStore_ChunkPool.h"
#include "include/XStore/XStore_WalRing.h"
#include "include/XStore/XStore_PreadPool.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_WireEncode.h"
#include "include/DataStructs/TimeStruct.h"
#include "include/DataStructs/FileRangeLock.h"
#include <spdlog/fmt/fmt.h>
#include "include/Logger/Logger.h"
#include <algorithm>
#include <ctime>
#include <execution>
#include <fcntl.h>
#include <filesystem>
#include <optional>
#include <limits>
#include <unistd.h>

using namespace XStoreWireEncode;

// BATCH INSERT -- shared body with RangeInsert, see MultiRowInsert in XStore_Internal.h.
void XStore::BatchInsert(XStore_Proto::BatchInsert_REQ *proto_from_client, XStore_Proto::BatchInsert_REP *return_data,
                          xstore::MemoryPool::Clock::time_point deadline) {
    MultiRowInsert(proto_from_client, return_data, "BATCH INSERT", deadline);
}

// BATCH INSERT / RANGE INSERT straight from the received bytes -- see the declaration in XStore.h for the contract.
//
// A Request holding one BatchInsert_REQ (Request field 8) or RangeInsert_REQ (field 11; the same layout):
//   BatchInsert_REQ { RType (1, varint), dbName (2, string), repeated Data (3), durabilityMode (4, varint) }
//   Data            { timestamp (1, varint), data (2, RowData) }          RowData { repeated FData fieldData (1) }
// ScanInsertRequest walks only this framing. Every row stays a slice of the received bytes (offset, length, number of fields);
// the rows are parsed later, one at a time, into ONE reused RowData (WireRows::AppendTo), so no object tree of the whole request
// exists. Anything the scan does not recognise (a field it does not know, a singular field twice, a non-ASCII DB name, broken
// framing, a row that is not a plain run of FData entries) makes it return false and the caller uses the parsed path, so the
// behaviour for such input, including failing it, is the old code's. The ONE exception is Request.timeoutMs (field 50, varint):
// a single well-formed trailing occurrence of it, and nothing else, is read out rather than declined -- see the 2026-10-28
// memory-guard handoff item 4.
namespace {

struct WireRef {
    uint64_t timestamp = 0;
    uint32_t offset = 0;   // of the RowData bytes, from the start of the Request
    uint32_t length = 0;
    uint32_t fields = 0;   // number of FData entries in the slice, counted by the scan
};

bool ReadVarint(const uint8_t *&p, const uint8_t *end, uint64_t &value) {
    value = 0;
    for (int shift = 0; shift < 64 && p < end; shift += 7) {
        const uint8_t byte = *p++;
        value |= static_cast<uint64_t>(byte & 0x7F) << shift;
        if ((byte & 0x80) == 0) return true;
    }
    return false;
}

// RowData bytes -> the number of entries; false unless the slice is exactly a run of `fieldData` (tag 0x0A) entries.
bool CountRowFields(const uint8_t *p, const uint8_t *end, uint32_t &fields) {
    fields = 0;
    while (p < end) {
        if (*p++ != 0x0A) return false;
        uint64_t length = 0;
        if (!ReadVarint(p, end, length) || length > static_cast<uint64_t>(end - p)) return false;
        p += length;
        ++fields;
    }
    return true;
}

bool ScanData(const uint8_t *base, const uint8_t *p, const uint8_t *end, WireRef &ref) {
    bool seen_timestamp = false, seen_row = false;
    const uint8_t *row = base;
    size_t row_length = 0;
    while (p < end) {
        uint64_t tag = 0, value = 0;
        if (!ReadVarint(p, end, tag)) return false;
        if (tag == 0x08) {   // timestamp
            if (seen_timestamp || !ReadVarint(p, end, value)) return false;
            seen_timestamp = true;
            ref.timestamp = value;
        } else if (tag == 0x12) {   // data (RowData)
            if (seen_row || !ReadVarint(p, end, value) || value > static_cast<uint64_t>(end - p)) return false;
            seen_row = true;
            row = p;
            row_length = static_cast<size_t>(value);
            p += row_length;
        } else {
            return false;
        }
    }
    if (!CountRowFields(row, row + row_length, ref.fields)) return false;
    ref.offset = static_cast<uint32_t>(row - base);
    ref.length = static_cast<uint32_t>(row_length);
    return true;
}

bool ScanInsertRequest(const char *request, size_t size, uint8_t envelope_tag, std::string &db_name,
                       XStore_Proto::WalDurabilityMode &mode, std::vector<WireRef> &refs, uint32_t &timeout_ms) {
    timeout_ms = 0;
    if (size < 2 || size > static_cast<size_t>(std::numeric_limits<int>::max())) return false;
    const uint8_t *base = reinterpret_cast<const uint8_t *>(request);
    const uint8_t *p = base, *end = base + size;
    if (*p++ != envelope_tag) return false;
    uint64_t body_length = 0;
    if (!ReadVarint(p, end, body_length) || body_length > static_cast<uint64_t>(end - p)) return false;
    const uint8_t *submsg_end = p + body_length;
    // Everything after the one insert submessage must be nothing, or exactly one trailing timeoutMs (Request field
    // 50, varint, tag byte (50<<3)|0 = 400): any other trailing bytes decline, same as any other field this scan
    // does not recognise.
    if (submsg_end != end) {
        const uint8_t *q = submsg_end;
        uint64_t tag = 0, value = 0;
        if (!ReadVarint(q, end, tag) || tag != 400 || !ReadVarint(q, end, value) || value > 0xFFFFFFFFULL || q != end) return false;
        timeout_ms = static_cast<uint32_t>(value);
    }
    bool seen_rtype = false, seen_name = false, seen_mode = false;
    while (p < submsg_end) {
        uint64_t tag = 0, value = 0;
        if (!ReadVarint(p, submsg_end, tag)) return false;
        if (tag == 0x08) {   // RType: not used by the insert, only checked to be a lone varint
            if (seen_rtype || !ReadVarint(p, submsg_end, value)) return false;
            seen_rtype = true;
        } else if (tag == 0x12) {   // dbName
            if (seen_name || !ReadVarint(p, submsg_end, value) || value > static_cast<uint64_t>(submsg_end - p)) return false;
            seen_name = true;
            // proto3 strings are validated as UTF-8 when parsed; plain ASCII is trivially valid, anything else is left to the parsed path.
            for (uint64_t i = 0; i < value; ++i) {
                if (p[i] >= 0x80) return false;
            }
            db_name.assign(reinterpret_cast<const char *>(p), static_cast<size_t>(value));
            p += value;
        } else if (tag == 0x1A) {   // one Data entry
            if (!ReadVarint(p, submsg_end, value) || value > static_cast<uint64_t>(submsg_end - p)) return false;
            WireRef ref;
            if (!ScanData(base, p, p + value, ref)) return false;
            refs.push_back(ref);
            p += value;
        } else if (tag == 0x20) {   // durabilityMode
            if (seen_mode || !ReadVarint(p, submsg_end, value) || value > 0x7FFFFFFF || !XStore_Proto::WalDurabilityMode_IsValid(static_cast<int>(value))) return false;
            seen_mode = true;
            mode = static_cast<XStore_Proto::WalDurabilityMode>(value);
        } else {
            return false;
        }
    }
    return true;
}

// The rows of a scanned request, read straight from the received bytes. A row is validated and packed in one pass when its record is
// built (RowLayout::PackFromWire): no RowData is parsed. A row the wire reader cannot take (not well-formed protobuf RowData, or a field
// this server does not know) comes back kMalformed, and the caller then takes the parsed path: that fails a request that is not
// protobuf, and rejects, row by row, one that is protobuf but carries unknown fields (PackStatus::kUnknownField).
class WireRows {
public:
    WireRows(const char *base, std::vector<WireRef> refs) : base_(base), refs_(std::move(refs)) {}
    int Size() const { return static_cast<int>(refs_.size()); }
    uint64_t Timestamp(int i) const { return refs_[static_cast<size_t>(i)].timestamp; }
    int FieldCount(int i) const { return static_cast<int>(refs_[static_cast<size_t>(i)].fields); }
    // Stable, like the parsed path: the last occurrence of a duplicate timestamp wins.
    void SortByTimestamp() {
        std::stable_sort(refs_.begin(), refs_.end(), [](const WireRef &a, const WireRef &b) { return a.timestamp < b.timestamp; });
    }
    template <typename Record>
    xstore::layout::PackResult AppendTo(Record &record, int i) {
        const WireRef &ref = refs_[static_cast<size_t>(i)];
        return record.has_obs ? record.AppendWireRowWithObs(ref.timestamp, base_ + ref.offset, ref.length)
                              : record.AppendWireRow(ref.timestamp, base_ + ref.offset, ref.length);
    }

private:
    const char *base_;
    std::vector<WireRef> refs_;
};

}  // namespace

template <typename Rep>
bool XStore::InsertFromWire(const char *request, size_t size, uint8_t envelope_tag, Rep *return_data, const char *op,
                            xstore::MemoryPool::Clock::time_point pickup) {
    std::string db_name;
    XStore_Proto::WalDurabilityMode mode = XStore_Proto::ASYNC;   // the proto default when the field is absent
    std::vector<WireRef> refs;
    uint32_t timeout_ms = 0;
    if (!ScanInsertRequest(request, size, envelope_tag, db_name, mode, refs, timeout_ms)) return false;
    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
    if (timeout_ms > 0 && xstore::MemoryPool::Clock::now() >= deadline) {
        // The client had already given up by the time this request's bytes were picked up: handled (a reply is
        // still produced), but nothing is read any further, parsed, or enqueued.
        SetTaggedStatus(return_data->mutable_insertstatus(), "[ERROR] ",
                         fmt::format("[{}] - abandoned: the client's {} ms deadline had already passed", op, timeout_ms));
        return true;
    }
    WireRows rows(request, std::move(refs));
    return MultiRowInsertRows(rows, db_name, mode, return_data, op, deadline, size);
}

bool XStore::BatchInsertFromWire(const char *request, size_t size, XStore_Proto::BatchInsert_REP *return_data,
                                  xstore::MemoryPool::Clock::time_point pickup) {
    return InsertFromWire(request, size, /*Request.batchInsert = 8: (8 << 3) | 2*/ 0x42, return_data, "BATCH INSERT", pickup);
}

bool XStore::RangeInsertFromWire(const char *request, size_t size, XStore_Proto::RangeInsert_REP *return_data,
                                  xstore::MemoryPool::Clock::time_point pickup) {
    return InsertFromWire(request, size, /*Request.rangeInsert = 11: (11 << 3) | 2*/ 0x5A, return_data, "RANGE INSERT", pickup);
}

namespace {
// BatchQuery's thread_local lock list is released above this many entries (512 KB) instead of kept for the next call.
constexpr size_t BATCH_LOCK_OFFSETS_KEEP = 65536;
} // namespace

// BATCH QUERY (streamed) -- see XStore.h's declaration comment for the
// contract. Mirrors BatchQuery's structure exactly (sort/bucket/lock, the
// same pread-not-mmap fd path since BatchQuery's scattered access pattern
// still degrades badly under mmap -- see BatchQuery's comment on that), down
// to holes being OMITTED rather than encoded as empty entries (unlike
// RangeQuery). The only real difference is what happens to each non-hole
// row: EncodeQueryResponseEntry writes its bytes straight into chunk_buf
// instead of building a UnaryQuery_REP/RowData/FData tree.
void XStore::BatchQuery(XStore_Proto::BatchQuery_REQ *proto_from_client, bool sort_time, size_t chunk_size_bytes,
                                 const std::function<void(std::string &&chunk, bool is_last)> &emit_chunk,
                                 xstore::MemoryPool::Clock::time_point deadline, bool streamed_reply) {
    BatchQueryJob job;
    job.db_name = proto_from_client->dbname();
    job.timestamps.assign(proto_from_client->timestamp().begin(), proto_from_client->timestamp().end());
    job.sort_time = sort_time;
    job.chunk_size_bytes = chunk_size_bytes;
    job.deadline = deadline;
    job.streamed_reply = streamed_reply;
    BatchQueryRun(job, emit_chunk, [] { return false; }, 0);
}

XStore::RunState XStore::BatchQueryRun(BatchQueryJob &job, const std::function<void(std::string &&chunk, bool is_last)> &emit_chunk,
                                       const std::function<bool()> &should_park, uint64_t slice_lease_bytes) {
    std::string db_name = job.db_name;
    ToUpperCase(db_name.begin(), db_name.end());

    const std::string &db_base_path_str = CachedDbBasePath(db_name);

    // The reply carries one status, the last one set, except that an [ERROR] is never replaced by a later [WARNING] (a missing year file in a
    // later group must not hide rows that could not be read).
    auto set_warning = [&](const char *tag, const std::string &body) {
        if (job.has_warning && job.last_warning.starts_with("[ERROR] ") && std::string_view(tag) != "[ERROR] ") return;
        job.has_warning = true;
        job.last_warning = tag;
        job.last_warning += body;
    };
    auto finish = [&](std::string &&chunk_buf) {
        if (job.has_warning) {
            AppendQueryStatus(chunk_buf, job.last_warning);
        }
        emit_chunk(std::move(chunk_buf), true);
    };

    const bool resumed = job.started;
    if (!resumed) {
        job.started = true;
        // Loaded BEFORE the cfg is read, as the deletes do: CfgEpochCurrent tells a resumed run whether the DB was removed meanwhile.
        job.cfg_epoch = CfgEpoch();
        if (!GetOrLoadCfg(db_name, db_base_path_str, job.cfg_struct, &job.layout)) {
            set_warning("[WARNING] ", fmt::format("[BATCH QUERY] [DB: {}] - {}.CFG does not exist", db_name, db_name));
            finish(std::string());
            return RunState::kDone;
        }

        // 64-bit product: timestamp_size() * rowlength() as two 32-bit ints wrapped negative past 2^31 bytes (70000 rows of 32000 bytes) and the request
        // was let through. As in RangeQuery, a streamed_reply is not limited to 2 GB (the lease below is).
        if (!job.streamed_reply && static_cast<int64_t>(job.timestamps.size()) * static_cast<int64_t>(job.layout->MaxEncodedRowBytes()) > static_cast<int64_t>(xstore::ReplyLimitBytes().load())) {
            set_warning("[WARNING] ", fmt::format("[BATCH QUERY] [DB: {}] - Query results is larger than 2GB or empty", db_name));
            finish(std::string());
            return RunState::kDone;
        }
    } else if (!CfgEpochCurrent(db_name, job.cfg_epoch)) {
        // Parked, and the DB was removed (maybe re-created) since: the rest of the request is stale. The rows already read stay in the reply.
        set_warning("[ERROR] ", fmt::format("[BATCH QUERY] [DB: {}] - The DB was removed while the request ran", db_name));
        finish(std::move(job.chunk_buf));
        return RunState::kDone;
    }
    const XStore_Proto::ConfigStruct &cfg_struct = job.cfg_struct;

    // The reply stays in memory until its chunks are written: reserve it from the process-wide pool, an upper bound (a requested row that does not
    // exist is left out of the reply). A run that may park reserves only its slice: a parked reply holds no lease.
    const uint64_t total_estimate = static_cast<uint64_t>(job.timestamps.size()) * (static_cast<uint64_t>(job.layout->MaxEncodedRowBytes()) + 16);
    const uint64_t reply_estimate = slice_lease_bytes == 0 ? total_estimate : std::min(total_estimate, slice_lease_bytes);
    std::shared_ptr<xstore::MemoryLease> reply_lease;
    if (const xstore::MemoryPool::Result leased = xstore::AcquireOperationLease(reply_estimate, job.deadline, reply_lease);
        leased != xstore::MemoryPool::Result::kGranted) {
        set_warning("[ERROR] ", xstore::OperationLeaseRejection("BATCH QUERY", db_name, leased, reply_estimate));
        finish(std::move(job.chunk_buf));
        return RunState::kDone;
    }

    if (!resumed) {
        if (job.sort_time) {
            SortBatch(job.timestamps.begin(), job.timestamps.end(),
                          [](const unsigned long long int& a, const unsigned long long int& b) {
                            return a < b;
            });
        }

        bool have_window = false;
        unsigned short int curr_year = 0;
        int64_t window_last_epoch = 0;
        for (size_t i = 0; i < job.timestamps.size(); i++) {
            unsigned long long int curr_time = job.timestamps[i];
            if (!job.sort_time || !have_window || static_cast<int64_t>(curr_time) > window_last_epoch) {
                TimeStruct curr_ts(curr_time, cfg_struct.timeresolution());
                curr_year = curr_ts.year;
                window_last_epoch = curr_ts.last_epoch;
                have_window = true;
            }
            AppendToYearBucket(job.year_groups, curr_year, static_cast<unsigned long long int>(i));
        }

        std::sort(job.year_groups.begin(), job.year_groups.end(),
                  [](const auto &a, const auto &b) { return a.first < b.first; });
        job.chunk_buf = xstore::ChunkPool::Instance().Take(job.chunk_size_bytes + 4096);
    }

    std::string &chunk_buf = job.chunk_buf;
    const size_t chunk_size_bytes = job.chunk_size_bytes;
    bool consumed_any = false;   // parking is only asked after one wave of this run: every run makes progress

    for (size_t group = job.group; group < job.year_groups.size(); ++group) {
        const unsigned short int year_key = job.year_groups[group].first;
        const std::vector<unsigned long long int> &indices = job.year_groups[group].second;
        const size_t start = group == job.group ? job.position : 0;   // a parked reply resumes inside its group
        if (start >= indices.size()) continue;
        const std::string &target_file = CachedYearFilePath(db_base_path_str, year_key);

        if (!IsFdCached(target_file) && std::filesystem::exists(target_file) == 0) {
            set_warning("[WARNING] ", fmt::format("[BATCH QUERY] [DB: {}] - {}.XSTORE does not exist", db_name, year_key));
            continue;
        }

        TimeStruct this_ts{static_cast<time_t>(job.timestamps[indices[start]]), cfg_struct.timeresolution()};

        std::shared_ptr<int> fd_handle = GetOrOpenFile(target_file, cfg_struct.rowlength(), this_ts.last_epoch - this_ts.first_epoch);
        if (!fd_handle) {
            set_warning("[ERROR] ", fmt::format("[BATCH QUERY] [DB: {}] - Unable to open {}.XSTORE", db_name, year_key));
            continue;
        }
        int fd = *fd_handle;
        // A row that could not be read (an I/O error, or a frozen block that could not be decoded) is unknown, not absent: it is left out and
        // the reply says so.
        bool read_failed = false;
        std::atomic<bool> wave_read_failed{false};
        const auto report_read_failure = [&] {
            if (read_failed) set_warning("[ERROR] ", fmt::format("[BATCH QUERY] [DB: {}] - Some rows of {}.XSTORE could not be read", db_name, year_key));
        };

        // BatchQuery's whole reason for pread-not-mmap is a scattered,
        // request-order access pattern (see the comment on that above) --
        // tell the kernel so it stops speculatively reading ahead pages
        // this loop is unlikely to touch next. Advisory only (no I/O, no
        // blocking), so it's cheap to call on every query even though the
        // fd is shared/cached across calls (GetOrOpenFile) -- each call
        // just overwrites the same advice flag on the open file
        // description, not a resource that accumulates or needs undoing.
        posix_fadvise(fd, 0, 0, POSIX_FADV_RANDOM);

        const size_t row_len = static_cast<size_t>(cfg_struct.rowlength());
        const size_t remaining = indices.size() - start;

        // READ locks on exactly the rows read (indices are in request order: only this lock list is sorted), so a
        // writer's rows in the gaps never wait for this query nor it for them. Past the cap: the min-to-max span.
        // thread_local scratch, reused: the guard is gone before the next year-group refills it. A resumed group locks
        // only the rows it has left.
        thread_local std::vector<unsigned long long int> lock_offsets;
        thread_local std::vector<FileRangeLock::Run> lock_runs;
        lock_offsets.resize(remaining);
        for (size_t i = 0; i < remaining; i++) {
            lock_offsets[i] = (job.timestamps[indices[start + i]] - this_ts.first_epoch) * row_len;
        }
        // O(n) check first: a request sent sorted (or sorted by sort_time) skips the O(n log n) sort.
        if (!std::is_sorted(lock_offsets.begin(), lock_offsets.end())) {
            std::sort(lock_offsets.begin(), lock_offsets.end());   // duplicates join their run in BuildLockRuns
        }
        BuildLockRuns(lock_offsets.data(), lock_offsets.size(), row_len, XStoreTunables::BATCH_QUERY_MAX_RUN_LOCKS,
                      lock_runs);
        // One huge query must not pin 8 bytes per row on every server thread that ever ran one (lock_runs is capped).
        if (lock_offsets.capacity() > BATCH_LOCK_OFFSETS_KEEP) std::vector<unsigned long long int>().swap(lock_offsets);
        FileRangeLockRunsGuard guard(target_file, lock_runs.data(), lock_runs.size(), FileRangeLock::LockType::READ);

        // Below the threshold, plain serial pread inline -- no job-submit +
        // semaphore-wait round trip for a handful of rows where that
        // overhead could plausibly exceed the work itself. The real
        // device-concurrency tuning knob lives on XStorePreadPool itself
        // (XStoreTunables::BATCH_QUERY_PREAD_POOL_SIZE_CAP), not here -- see
        // its comment in XStore_Tunables.h. Such a group is too small to be
        // worth parking in.
        if (remaining < XStoreTunables::BATCH_QUERY_PARALLEL_PREAD_MIN_ROWS) {
            thread_local std::vector<char> buffer_in;
            if (buffer_in.size() < row_len) {
                buffer_in.resize(row_len);
            }
            for (size_t k = start; k < indices.size(); ++k) {
                const unsigned long long int idx = indices[k];
                unsigned long long int timestamp = job.timestamps[idx];
                unsigned long long int offset = (timestamp - this_ts.first_epoch) * row_len;

                // A short read (or an error) must not leave the previous row, possibly another DB's, in the buffer: the unread bytes
                // are zero, i.e. a hole.
                // Frozen-aware: the map is looked up per call, under the runs' READ locks.
                const ssize_t pread_ret = xstore::frozen::Pread(target_file, fd, buffer_in.data(), row_len, static_cast<off_t>(offset));
                const size_t got = pread_ret > 0 ? static_cast<size_t>(pread_ret) : 0;
                if (got < row_len) std::memset(buffer_in.data() + got, 0, row_len - got);
                if (pread_ret < 0) read_failed = true;

                // A hole is OMITTED here, not encoded as an empty entry (unlike RangeQuery). So is a slot damaged on disk (a marker
                // other than 0 or 1, or an impossible column count: LiveAndSane logs it, rate-limited): spec section 4, reads never
                // trust the disk. buffer_in is a fixed-width binary buffer, not a C string.
                if (!job.layout->LiveAndSane(buffer_in.data())) {
                    continue;
                }

                EncodeQueryResponseEntry(chunk_buf, timestamp, buffer_in.data(), *job.layout);

                if (chunk_buf.size() >= chunk_size_bytes) {
                    emit_chunk(std::move(chunk_buf), false);
                    chunk_buf = xstore::ChunkPool::Instance().Take(chunk_size_bytes + 4096);
                }
            }
            report_read_failure();
            continue;
        }

        // Wave-parallel pread: fan the remaining indices out across
        // BATCH_QUERY_PREAD_WAVE_ROWS-sized waves. Within a wave, every
        // pread is submitted to the shared XStorePreadPool (pread takes its
        // offset as a parameter and doesn't touch shared file-position
        // state, so concurrent calls on the same fd need no locking; the
        // run guard above is a READ lock, so concurrent
        // readers inside it are fine too). Unlike a plain std::execution::
        // par_unseq fan-out, the pool's worker count is fixed and SHARED
        // across every concurrent BatchQuery call server-wide --
        // see XStoreTunables::BATCH_QUERY_PREAD_POOL_SIZE_CAP for why that
        // matters (a real device-concurrency cap, not just a per-call
        // limit two concurrent queries could still multiply past). The
        // encode pass that follows each wave is single-threaded and walks
        // indices in original request order, so the emitted byte stream is
        // identical to the serial path's regardless of which pool worker
        // happened to finish first. Wave size (not the full indices.size())
        // bounds the scratch buffer to a fixed footprint independent of
        // batch size, preserving BatchQuery's server-memory-bounded
        // design -- decoupled from the pool's worker count on purpose, see
        // XStore_Tunables.h.
        // NOT thread_local: this buffer is written by XStorePreadPool's
        // WORKER threads (via the [&]-captured lambda below) and read back
        // on THIS thread once ParallelFor returns. thread_local storage is
        // deliberately exempt from lambda capture (accessed like a global,
        // re-resolved to whichever thread is currently running the lambda
        // body) -- with thread_local here, each pool worker would write
        // into its OWN, never-resized, empty instance instead of this
        // call's actual buffer, corrupting/losing every row. A plain local
        // is genuinely captured by reference, so every worker touches the
        // same one instance this call already owns.
        std::vector<char> wave_buf;
        const size_t wave_rows = XStoreTunables::BATCH_QUERY_PREAD_WAVE_ROWS;
        wave_buf.resize(wave_rows * row_len);
        for (size_t wave_start = start; wave_start < indices.size(); wave_start += wave_rows) {
            // Between two waves nothing is in flight: every row read so far is in chunk_buf or was emitted. The locks go with the guard.
            if (consumed_any && should_park()) {
                report_read_failure();
                job.group = group;
                job.position = wave_start;
                return RunState::kParked;
            }
            consumed_any = true;
            const size_t wave_end = std::min(indices.size(), wave_start + wave_rows);
            const unsigned long long int *wave_base = indices.data() + wave_start;

            XStorePreadPool::ParallelFor(wave_end - wave_start, [&](size_t local_i) {
                const unsigned long long int timestamp = job.timestamps[wave_base[local_i]];
                const unsigned long long int offset = (timestamp - this_ts.first_epoch) * row_len;
                // Same short-read rule as the serial path above.
                char *slot = wave_buf.data() + local_i * row_len;
                const ssize_t pread_ret = xstore::frozen::Pread(target_file, fd, slot, row_len, static_cast<off_t>(offset));
                const size_t got = pread_ret > 0 ? static_cast<size_t>(pread_ret) : 0;
                if (got < row_len) std::memset(slot + got, 0, row_len - got);
                if (pread_ret < 0) wave_read_failed.store(true, std::memory_order_relaxed);
            });
            if (wave_read_failed.load(std::memory_order_relaxed)) read_failed = true;

            for (size_t local_i = 0; local_i < wave_end - wave_start; local_i++) {
                const char *row_ptr = wave_buf.data() + local_i * row_len;

                // Same hole and damaged-slot check as the serial path above.
                if (!job.layout->LiveAndSane(row_ptr)) {
                    continue;
                }

                const unsigned long long int timestamp = job.timestamps[wave_base[local_i]];
                EncodeQueryResponseEntry(chunk_buf, timestamp, row_ptr, *job.layout);

                if (chunk_buf.size() >= chunk_size_bytes) {
                    emit_chunk(std::move(chunk_buf), false);
                    chunk_buf = xstore::ChunkPool::Instance().Take(chunk_size_bytes + 4096);
                }
            }
        }
        report_read_failure();
    }

    finish(std::move(chunk_buf));
    return RunState::kDone;
}

// BATCH DELETE
XStore_Proto::BatchDelete_REP XStore::BatchDelete(XStore_Proto::BatchDelete_REQ *proto_from_client) {
    // Protobuf obj to be returned
    XStore_Proto::BatchDelete_REP to_return;
    std::string db_name = proto_from_client->dbname();
    int delete_count = 0;
    int failed_count = 0;
    std::string first_failure; // why the first failed row was not deleted

    // Ensure dbName string is all capitalized
    ToUpperCase(db_name.begin(), db_name.end());

    // Base directory of a DB
    const std::string &db_base_path_str = CachedDbBasePath(db_name);

    // Fetch cfgStruct from cache, loading from disk on first use. The cfg epoch is loaded BEFORE the cfg is read (see
    // UnaryDelete).
    const uint32_t cfg_epoch = CfgEpoch();
    XStore_Proto::ConfigStruct cfg_struct;
    if (!GetOrLoadCfg(db_name, db_base_path_str, cfg_struct)) {
        std::string err_msg = fmt::format("[BATCH DELETE] [DB: {}] - {}.CFG does not exist", db_name, db_name);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return to_return;
    }

    // IF db directory does not exist
    if (std::filesystem::is_directory(db_base_path_str) == 0) {
        std::string err_msg = fmt::format("[BATCH DELETE] [DB: {}] - DB does not exist", db_name);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[WARNING] ", err_msg);
        spdlog::warn(err_msg);
        return to_return;
    }

    // Assuming incoming batch query is unsorted
    //  -> Ascending sort
    SortBatch(proto_from_client->mutable_timestamp()->begin(), proto_from_client->mutable_timestamp()->end(),
              [](const unsigned long long int& a, const unsigned long long int& b) {
                return a < b;
    });

    // Organize incoming batch delete timestamps into year buckets -- flat
    // vector + linear scan (see AppendToYearBucket), not std::map.
    YearBucketMap data_map;

    // Granularity check -- TimeStruct instead of gmtime_r (gmtime_r always
    // treated the raw timestamp as whole seconds regardless of
    // CfgStruct.timeresolution(), silently mis-bucketing MILLISECOND/
    // MICROSECOND DBs into the wrong year -- same bug class TimeStruct
    // already fixed for Insert/Query, just never carried over here), plus
    // the same window-reuse BatchInsert uses. Unconditionally safe here
    // (unlike BatchQuery's SortTime-gated version) since this batch is
    // always sorted ascending just above, with no unsorted-input toggle.
    bool have_window = false;
    unsigned short int curr_year = 0;
    int64_t window_last_epoch = 0;
    for (int i = 0; i < proto_from_client->timestamp_size(); i++) {
        unsigned long long int curr_time = proto_from_client->timestamp(i);
        if (!have_window || static_cast<int64_t>(curr_time) > window_last_epoch) {
            TimeStruct row_ts(static_cast<time_t>(curr_time), cfg_struct.timeresolution());
            curr_year = row_ts.year;
            window_last_epoch = row_ts.last_epoch;
            have_window = true;
        }
        AppendToYearBucket(data_map, curr_year, static_cast<unsigned long long int>(i));
    }

    // The DB was removed since the cfg read: checked before and after each year-group's open, as in UnaryDelete. Rows
    // of earlier groups went from the removed DB's files; the rest of the request is stale too.
    const auto removed_meanwhile = [&]() {
        std::string err_msg = fmt::format("[BATCH DELETE] [DB: {}] - The DB was removed while the request ran", db_name);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
        spdlog::error(err_msg);
        return to_return;
    };

    // Iterate through each key (year) of dataMap
    for (const std::pair<unsigned short int, std::vector<unsigned long long int>> &pair : data_map) {
        unsigned short int year_key = pair.first;
        const std::vector<unsigned long long int> &indices = pair.second;
        const std::string &target_file = CachedYearFilePath(db_base_path_str, year_key);

        // IF target file does NOT exist
        if (std::filesystem::exists(target_file) == 0) {
            std::string warning_msg = fmt::format("[BATCH DELETE] [DB: {}] - {}.XSTORE does not exist", db_name, year_key);
            SetTaggedStatus(to_return.mutable_deletestatus(), "[WARNING] ", warning_msg);
            spdlog::warn(warning_msg);
            continue;
        }
        if (!CfgEpochCurrent(db_name, cfg_epoch)) return removed_meanwhile();

        TimeStruct this_ts{static_cast<time_t>(proto_from_client->timestamp(indices.front())), cfg_struct.timeresolution()};

        // Cached fd instead of a fresh fopen()/fclose() per year-group --
        // fallocate64() just needs a plain fd (punching holes isn't an mmap
        // operation), and GetOrOpenFile already hands one back with no
        // FILE*/fileno() layer needed. Existence was already confirmed
        // above, so O_CREAT/ftruncate here are no-ops, same reasoning as
        // BatchQuery's fd-cache use. Held through the fallocate64() loop
        // below so a concurrent eviction on another thread can't close this
        // fd mid-delete -- see FdShard's comment in XStore.h.
        std::shared_ptr<int> fd_handle = GetOrOpenFile(target_file, cfg_struct.rowlength(), this_ts.last_epoch - this_ts.first_epoch);
        if (!fd_handle) {
            std::string err_msg = fmt::format("[BATCH DELETE] [DB: {}] - Unable to open {}.XSTORE", db_name, year_key);
            SetTaggedStatus(to_return.mutable_deletestatus(), "[ERROR] ", err_msg);
            spdlog::error(err_msg);
            continue;
        }
        int fd = *fd_handle;

        // WRITE locks on exactly this year-group's runs of rows, taken all at once -- indices is sorted ascending
        // (the whole batch was sorted by timestamp above), so the offsets are too. Rows in the gaps (a scattered
        // writer's, a reader's) do not conflict; past the cap the group locks its min-to-max span. The fallocate64
        // calls below still can't be coalesced into one, though: timestamps here are randomly distributed, not
        // contiguous, so punching one big range would also deallocate OTHER rows' data sitting in the gaps between
        // the requested points. thread_local scratch, reused: the guard is gone before the next year-group refills it.
        thread_local std::vector<unsigned long long int> lock_offsets;
        thread_local std::vector<FileRangeLock::Run> lock_runs;
        // As in BatchQuery, a huge group's scratch is given back: at the end of the group, however it ends (the thaw below still reads it).
        const struct ShrinkAtExit {
            std::vector<unsigned long long int> &offsets;
            ~ShrinkAtExit() {
                if (offsets.capacity() > BATCH_LOCK_OFFSETS_KEEP) std::vector<unsigned long long int>().swap(offsets);
            }
        } shrink_lock_offsets{lock_offsets};
        lock_offsets.resize(indices.size());
        for (size_t i = 0; i < indices.size(); i++) {
            lock_offsets[i] = (proto_from_client->timestamp(indices[i]) - this_ts.first_epoch) * cfg_struct.rowlength();
        }
        BuildLockRuns(lock_offsets.data(), lock_offsets.size(), cfg_struct.rowlength(),
                      XStoreTunables::BATCH_DELETE_MAX_RUN_LOCKS, lock_runs);

        {
            // Lock prior to file OP. Cold-block compression: the rows' frozen blocks are thawed first (a punch inside an image destroys the
            // block), and the locks kept only once all of them are raw (XStore_FrozenFile.h, "writers"). A refused group fails its rows.
            std::optional<FileRangeLockRunsGuard> guard;
            try {
                if (!xstore::frozen::LockThawedRows(
                        target_file, fd, lock_offsets.data(), lock_offsets.size(), static_cast<uint16_t>(cfg_struct.rowlength()),
                        [&] { guard.emplace(target_file, lock_runs.data(), lock_runs.size(), FileRangeLock::LockType::WRITE); }, [&] { guard.reset(); },
                        [&] { return !CfgEpochCurrent(db_name, cfg_epoch); })) {
                    return removed_meanwhile();
                }
            } catch (const std::exception &e) {
                if (failed_count == 0) first_failure = e.what();
                failed_count += static_cast<int>(indices.size());
                spdlog::error("[BATCH DELETE] [DB: {}] - {} item(s) in {}.XSTORE not deleted: {}", db_name, indices.size(), year_key, e.what());
                continue;
            }

            // The binding check (see UnaryDelete): after the open and the locks, before the zone map or any punch.
            // Per request: one CfgEpoch load; per year-group: two more (before the open and here), none per row.
            if (!CfgEpochCurrent(db_name, cfg_epoch)) return removed_meanwhile();

            // Union of the successful punches: ONE dirty note per year-group (one tracker lock) instead of one per
            // row. Over-marks the unpunched gaps between rows, which only costs the checkpoint a slightly wider
            // fdatasync range.
            unsigned long long int punched_begin = std::numeric_limits<unsigned long long int>::max();
            unsigned long long int punched_end = 0;
            // The zone map still counts these rows: flag each distinct block once, before its rows go. Rows are
            // sorted, so a block's rows are adjacent.
            const ZoneMapFile::Pin zmap = OpenZoneMapForDelete(db_base_path_str, year_key, cfg_struct);
            if (zmap.get() == nullptr) {
                if (failed_count == 0) first_failure = "zone map could not be opened";
                failed_count += static_cast<int>(indices.size());
                continue;
            }
            const uint64_t rows_per_block = zmap->RowsPerBlockValue();
            uint64_t marked_block = std::numeric_limits<uint64_t>::max();
            for (unsigned long long int idx : indices) {
                const unsigned long long int row = proto_from_client->timestamp(idx) - this_ts.first_epoch;
                unsigned long long int offset = row * cfg_struct.rowlength();

                const uint64_t block = BlockIndexForRow(row, rows_per_block);
                if (block != marked_block) {
                    zmap->MarkInexact(row, row);
                    marked_block = block;
                }

                // Deallocate data according to N bytes from rowLength
                if (fallocate64(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, offset, cfg_struct.rowlength()) == 0) {
                    punched_begin = std::min(punched_begin, offset);
                    punched_end = std::max(punched_end, offset + cfg_struct.rowlength());
                    delete_count++;
                } else {
                    if (failed_count++ == 0) first_failure = fmt::format("fallocate failed: {}", strerror(errno));
                }
            }
            // The punches are a metadata change fdatasync must cover: mark the file so the next checkpoint cycle
            // (and the final one at a clean stop) syncs it. No ring record carries it.
            if (punched_end != 0) walring::Dirty().Note(nullptr, target_file, punched_begin, punched_end, 0);
        }
    }
    std::string info_msg = fmt::format("[BATCH DELETE] [DB: {}] - Deleted {} items", db_name, delete_count);
    if (failed_count > 0) {
        // SetTaggedStatus overwrites the single status string, so the failure is folded into the one message.
        std::string warn_msg = fmt::format("{}; {} item(s) could not be deleted ({})", info_msg, failed_count,
                                           first_failure);
        SetTaggedStatus(to_return.mutable_deletestatus(), "[WARNING] ", warn_msg);
        spdlog::warn(warn_msg);
        return to_return;
    }
    SetTaggedStatus(to_return.mutable_deletestatus(), "[INFO] ", info_msg);
    spdlog::info(info_msg);
    return to_return;
}
