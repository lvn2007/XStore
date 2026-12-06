#include "include/Networking/ZMQ_Server.h"
#include "include/Networking/ZMQ_Broker.h"
#include "include/Networking/ZMQ_StreamFlow.h"
#include "include/Networking/XStore_WireFrame.h"
#include "include/Networking/ZMQ_WireConfig.h"
#include "include/XStore/XStore_Backpressure.h"
#include "include/XStore/XStore_ScanLock.h"
#include "include/XStore/XStore_ChunkPool.h"
#include <google/protobuf/arena.h>
#include <algorithm>
#include <cerrno>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <chrono>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <new>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

namespace {

// Physical core count from /proc/cpuinfo (Linux-only, like the rest of this project: pwritev, posix_fallocate) by counting
// distinct (physical id, core id) pairs; hardware_concurrency() only reports the logical CPU count. Used to charge the
// BatchQuery pread pool (ZmqServer::PreadPoolReserved), not to size the worker pool: see DefaultThreadCount.
int ReadPhysicalCoreCount() {
    std::ifstream cpuinfo("/proc/cpuinfo");
    if (!cpuinfo.is_open()) return 0;

    std::set<std::pair<int, int>> cores; // (physical_id, core_id)
    int physical_id = -1;
    std::string line;
    while (std::getline(cpuinfo, line)) {
        auto colon = line.find(':');
        if (colon == std::string::npos) continue;
        std::string key = line.substr(0, colon);
        std::string value = line.substr(colon + 1);
        // Trim trailing whitespace off the key (fields are "name\t: value").
        while (!key.empty() && (key.back() == ' ' || key.back() == '\t')) key.pop_back();

        if (key == "physical id") {
            try { physical_id = std::stoi(value); } catch (...) { physical_id = -1; }
        } else if (key == "core id" && physical_id >= 0) {
            try {
                cores.insert({physical_id, std::stoi(value)});
            } catch (...) {
                // Malformed line -- skip rather than crash boot over a
                // parsing edge case; falls through to the hardware_
                // concurrency fallback below if this leaves the set empty.
            }
        }
    }
    return static_cast<int>(cores.size());
}

// The chunk size of a reply sent as separate messages (Request.streamOk), XStoreTunables::STREAMED_REPLY_CHUNK_SIZE_BYTES unless
// XSTORE_STREAM_CHUNK_BYTES overrides it (read once).
size_t StreamChunkBytes() {
    static const size_t chunk_bytes = [] {
        const char *env = std::getenv("XSTORE_STREAM_CHUNK_BYTES");
        char *end = nullptr;
        const unsigned long long value = env != nullptr ? std::strtoull(env, &end, 10) : 0;
        return (env != nullptr && end != env && *end == '\0' && value > 0) ? static_cast<size_t>(value) : XStoreTunables::STREAMED_REPLY_CHUNK_SIZE_BYTES;
    }();
    return chunk_bytes;
}

}  // namespace

int ZmqServer::PhysicalCoreCount() {
    const int physical = ReadPhysicalCoreCount();
    if (physical > 0) return physical;
    // /proc/cpuinfo unavailable or unparseable (non-Linux, containerized/restricted environment): assume SMT2.
    const unsigned logical = std::thread::hardware_concurrency();
    return logical >= 2 ? static_cast<int>(logical / 2) : 1;
}

// One worker per LOGICAL core. A SYNC insert holds its worker for the whole fsync, so this is also the number of SYNC
// calls in flight, and group commit batches more records per fsync the more there are. Measured on Mystic (16 physical
// cores, 32 logical; real server alone, 8 client nodes, rotated arms with a baseline-vs-baseline control), 32 workers
// against 16: 20-row SYNC inserts 1.45x (32 client threads) to 1.64x (128), inserts next to light range queries 2.0x
// inserts / 2.0x queries (query p99 0.63x), next to CPU-saturating queries 1.18x / 1.24x (p99 0.85x); bulk 1000-row
// SYNC, queries alone and reads next to one writer unchanged within noise. 64 workers (past the logical count) cost
// inserts ~9% when the cores were saturated, so this stops at the logical count. An earlier measurement (before the
// ready-based broker) found 32 workers ~6% worse at p50 under concurrent load because the WAL writers lost their free
// SMT siblings; the numbers above supersede it for the workloads tested, but it is a reason to check other hardware.
// Still overridable with -t/--threads.
int ZmqServer::DefaultThreadCount() {
    const unsigned logical = std::thread::hardware_concurrency();
    return logical > 0 ? static_cast<int>(logical) : 1;
}

int ZmqServer::SpareThreadCount(int workers, const char *env) {
    if (env != nullptr) {
        char *end = nullptr;
        const long value = std::strtol(env, &end, 10);
        if (end != env && *end == '\0' && value >= 0 && value <= 1024) return static_cast<int>(value);
    }
    return std::max(1, workers * static_cast<int>(XStoreTunables::ZMQ_SPARE_WORKERS_PERCENT) / 100);
}

size_t ZmqServer::HeavyRequestCap(int workers) {
    if (workers < 1) return 1;
    const size_t total = static_cast<size_t>(workers);
    const size_t reserved = total * XStoreTunables::ZMQ_HEAVY_REQUEST_RESERVED_WORKERS_PERCENT / 100;
    return std::max<size_t>(1, total - reserved);
}

size_t ZmqServer::PreadPoolReserved(int workers, int physical_cores) {
    return static_cast<size_t>(std::max(0, std::min(workers, physical_cores)));
}

namespace {
// A reply to one request leaves as ONE multipart message [client_id][empty][frame...] on the worker's DEALER socket: the
// broker counts the worker idle again only after the reply's last frame, so a request must get exactly one complete reply on
// every path, including after a handler threw mid-stream.
//
// A client that set Request.streamOk (AllowStreaming) gets the reply as MESSAGES, one per frame: [client_id][delimiter][frame],
// with a 1-byte delimiter on every message but the last (whose delimiter is empty, like a REQ socket's). ZeroMQ delivers a
// multipart message whole, so as one message the client could see no frame before the last was sent; as separate messages it
// can parse chunk k while chunk k+1 is still being read and sent. The broker keeps the worker busy until the empty delimiter.
// A reply of a single frame is byte for byte the same either way.
// dontwait: a connected inproc DEALER with HWM 0 never blocks on send.
class ReplyWriter {
    public:
        ReplyWriter(zmq::socket_t &socket, zmq::message_t &client_id) : socket(socket), client_id(client_id) {}

        void AllowStreaming(bool allow) { streaming = allow; }

        // The compressed frames this client can receive (Request.acceptCodecs, already masked with what this server offers): a chunk of at least
        // wire_compress_min_bytes then goes as a frame, unless the machine is busy or the chunk does not shrink.
        void SetAcceptCodecs(uint32_t mask) { accept_codecs = mask; }
        [[nodiscard]] uint32_t AcceptCodecs() const { return accept_codecs; }

        // The registry the broker cancels this reply through when its client is gone (ZMQ_GoneClients.h): the reply registers when it gets its window.
        void SetGoneClients(xstore::streamflow::GoneClients *registry) { gone = registry; }

        // The final frame of a reply this writer has to stop (a client that is not reading): a serialized REP of the call's type holding only the
        // status text, which the client merges into the reply it parsed so far (queryStatus). Set by the four row calls.
        void SetStopFrame(std::function<std::string(const std::string &)> make_frame) { make_stop_frame = std::move(make_frame); }

        // A chunk of a row reply. A chunk of a streamed reply that is big enough is sent without a copy and counted against this reply's window and
        // the server's queue limit (xstore::streamflow): the worker may wait here while the client is not taking the reply, and the reply is stopped
        // with a status in its last frame if the client stalls or the server's queue is full. The chunks that follow a stopped reply are dropped.
        void SendChunk(std::string &&chunk, bool last) {
            if (stopped) return;
            // The accounted path is chosen, and the window charged, on the RAW size, as without compression: a frame that compresses under
            // min_chunk_bytes must not switch off flow control, parking, the stall stop and GoneClients for its reply. The charge overstates the
            // bytes queued by the compression ratio, which is conservative: a reply parks and stops exactly as it would uncompressed.
            const size_t raw_size = chunk.size();
            const bool accounted = streaming && raw_size >= xstore::streamflow::Get().min_chunk_bytes;
            MaybeCompress(chunk);
            if (!accounted) {
                Send(zmq::buffer(chunk), last);
                xstore::ChunkPool::Instance().Put(std::move(chunk));   // copied into the message: the buffer is free again
                return;
            }
            if (!window) {
                window = std::make_shared<xstore::streamflow::ReplyWindow>();
                if (gone != nullptr) gone->Register(std::string_view(client_id.data<char>(), client_id.size()), window);
            }
            const xstore::streamflow::Verdict verdict = window->Admit(raw_size, !parkable);
            if (verdict != xstore::streamflow::Verdict::kSend) {
                Stop("the client was not taking the reply");
                return;
            }
            struct Holder {
                std::string data;
                std::shared_ptr<xstore::streamflow::ReplyWindow> window;
                size_t size;
            };
            auto *holder = new Holder{std::move(chunk), window, raw_size};   // size: what Admit charged, released by Done
            zmq::message_t message(holder->data.data(), holder->data.size(), [](void *, void *hint) {
                auto *h = static_cast<Holder *>(hint);
                h->window->Done(h->size);
                xstore::ChunkPool::Instance().Put(std::move(h->data));   // written to the connection: the buffer goes back to the encoders
                delete h;
            }, holder);
            SendFrame(message, last);
        }

        // Park and resume (ZMQ_ParkedReplies.h). A parkable reply never waits for its window in SendChunk: its producer asks WindowFull() between scan
        // chunks and parks instead. Park() sends the release message [client_id][0x02 + token]: the client sees a bare delimiter, the broker frees this
        // worker. After it Finish() does nothing: the reply goes on when a worker resumes it.
        void MarkParkable() { parkable = true; }
        // Also true for a reply whose client is gone: the producer stops like a parking one, and the worker that resumes the reply only ends it.
        bool WindowFull() const { return window && (window->Cancelled() || window->ShouldPark(xstore::streamflow::Get().window_bytes)); }
        const std::shared_ptr<xstore::streamflow::ReplyWindow> &Window() const { return window; }
        bool Parked() const { return parked; }
        void Park(uint64_t token) {
            zmq::message_t id;
            id.copy(client_id);
            socket.send(id, zmq::send_flags::dontwait | zmq::send_flags::sndmore);
            const std::string delimiter = xstore::parked::ReleaseDelimiter(token);
            socket.send(zmq::buffer(delimiter), zmq::send_flags::dontwait);
            parked = true;
        }
        // A writer for the next part of a parked reply (its earlier messages were sent by the writer of an earlier run).
        void Resume(std::shared_ptr<xstore::streamflow::ReplyWindow> reply_window) {
            streaming = true;
            parkable = true;
            parked = false;
            state = State::OPEN;
            window = std::move(reply_window);
        }
        // Ends the reply with a status instead of the rest of its rows (a client that does not take it).
        void StopWith(const char *why) { Stop(why); }
        // Ends the reply of a handler that threw (a scan over frozen blocks that could not decode them, say): with its stop frame carrying
        // `status` when it has one, so the client sees an error instead of a reply that looks complete but is short (plan amendment F7).
        // Otherwise (no stop frame for this request type) the empty last frame of Finish().
        void FailWith(const std::string &status) {
            if (state == State::DONE || parked) return;
            if (!make_stop_frame) {
                Finish();
                return;
            }
            const std::string frame = make_stop_frame(status);
            zmq::message_t message(frame.data(), frame.size());
            SendFrame(message, true);
        }

        // A frame after the reply's last one is dropped: sent bare it would
        // reach the broker as a second reply and queue this worker twice.
        void Send(zmq::message_t &frame, bool last) { SendFrame(frame, last); }
        void Send(zmq::const_buffer frame, bool last) { SendFrame(frame, last); }

        // Completes the reply with an empty last frame unless it is already
        // complete: a single empty frame if nothing was sent yet, or the
        // terminator of a streamed reply cut short (same frames a REP socket
        // used to send in that case).
        void Finish() {
            if (state == State::DONE || parked) return;
            zmq::message_t empty;
            Send(empty, true);
        }

    private:
        enum class State { NONE, OPEN, DONE };

        template <typename Frame>
        void SendFrame(Frame &&frame, bool last) {
            if (state == State::DONE) return;
            if (streaming) {
                BeginStreamedMessage(last);
                socket.send(frame, zmq::send_flags::dontwait);
            } else {
                Open();
                socket.send(frame, Flags(last));
            }
            state = last ? State::DONE : State::OPEN;
        }

        static zmq::send_flags Flags(bool last) {
            return last ? zmq::send_flags::dontwait : (zmq::send_flags::dontwait | zmq::send_flags::sndmore);
        }

        void Open() {
            if (state != State::NONE) return;
            socket.send(client_id, Flags(false));
            socket.send(zmq::message_t(), Flags(false));
            state = State::OPEN;
        }

        // [client_id][delimiter], the front of one streamed message; the caller sends its frame next. client_id is copied (a
        // reference-counted handle, not the bytes): sending a message empties it and every message needs it.
        void BeginStreamedMessage(bool last) {
            zmq::message_t id;
            id.copy(client_id);
            socket.send(id, zmq::send_flags::dontwait | zmq::send_flags::sndmore);
            if (last) {
                socket.send(zmq::message_t(), zmq::send_flags::dontwait | zmq::send_flags::sndmore);
            } else {
                constexpr char MORE_FOLLOWS = '\x01';
                socket.send(zmq::buffer(&MORE_FOLLOWS, 1), zmq::send_flags::dontwait | zmq::send_flags::sndmore);
            }
        }

        // Ends the reply with a status instead of the rest of its rows.
        void Stop(const char *why) {
            stopped = true;
            spdlog::warn("[NETWORKING] - Streamed reply stopped: {}", why);
            if (state == State::DONE) return;
            const std::string status = std::string("[ERROR] The reply was stopped: ") + why + " (XSTORE_STREAM_* limits); the rows before this point were delivered";
            if (make_stop_frame) {
                const std::string frame = make_stop_frame(status);
                zmq::message_t message(frame.data(), frame.size());
                SendFrame(message, true);
            } else {
                Finish();
            }
        }

        // Compresses a chunk into a frame, in place. The caller's next chunk is produced while this one is on the wire (the send below is
        // asynchronous), so compression and transmission overlap without a thread of their own.
        void MaybeCompress(std::string &chunk) {
            // Streamed replies only (the spec's scope): a client that did not set streamOk reads the reply with a REQ socket as one multipart message
            // that nothing inflates, whatever it put in acceptCodecs.
            if (!streaming || (accept_codecs & xstore_wire::CODEC_MASK_ZSTD) == 0 || chunk.empty()) return;
            const xstore::wire::Config config = xstore::wire::Get();
            if (chunk.size() < config.min_bytes || chunk.size() > xstore_wire::MAX_RAW_BYTES || xstore::scanlock::BusyFraction() > config.max_busy) return;
            const size_t bound = xstore_wire::FrameBound(chunk.size());
            std::string frame;
            bool incompressible = false;
            try {
                frame = xstore::ChunkPool::Instance().Take(bound);   // the frame's buffer returns to the pool once sent, like a raw chunk's
                frame.resize_and_overwrite(bound, [&](char *out, size_t capacity) {
                    return xstore_wire::Compress(chunk.data(), chunk.size(), config.level, out, capacity, &incompressible);
                });
            } catch (const std::bad_alloc &) {
                return;   // no memory for the frame: this chunk goes raw
            }
            xstore::wire::Stats &stats = xstore::wire::GlobalStats();
            if (frame.empty()) {
                (incompressible ? stats.replies_sent_raw_incompressible : stats.reply_compress_errors).fetch_add(1, std::memory_order_relaxed);
                xstore::ChunkPool::Instance().Put(std::move(frame));
                return;
            }
            stats.replies_compressed.fetch_add(1, std::memory_order_relaxed);
            stats.reply_raw_bytes.fetch_add(chunk.size(), std::memory_order_relaxed);
            stats.reply_wire_bytes.fetch_add(frame.size(), std::memory_order_relaxed);
            xstore::ChunkPool::Instance().Put(std::move(chunk));   // the raw buffer goes back to the encoders
            chunk = std::move(frame);
        }

        zmq::socket_t &socket;
        zmq::message_t &client_id;
        State state = State::NONE;
        bool streaming = false;
        bool stopped = false;
        bool parkable = false;
        bool parked = false;
        uint32_t accept_codecs = 0;
        xstore::streamflow::GoneClients *gone = nullptr;
        std::function<std::string(const std::string &)> make_stop_frame;
        std::shared_ptr<xstore::streamflow::ReplyWindow> window;
};

// The bookmark of a parked streamed reply: what a worker needs to carry it on. `run` does one stretch of the call and returns true when the reply is
// complete (its last chunk was sent), false when it parked again (should_park asked at a boundary). It holds the call's own bookmark (e.g. the
// RangeQueryJob) and runs on whichever worker resumes the reply, with that worker's XStore (XStore objects hold no per-request state).
struct ParkedReply {
    zmq::message_t client_id;
    std::shared_ptr<xstore::streamflow::ReplyWindow> window;
    std::function<std::string(const std::string &)> make_stop_frame;
    std::function<bool(XStore &, ReplyWriter &, const std::function<bool()> &)> run;
    uint32_t accept_codecs = 0;   // the writer that resumes the reply compresses its chunks like the first one did
};

// One stretch of a parkable reply, on the worker that got the request or resumed the reply. If the call parks, the reply is registered BEFORE the
// release message is sent (the broker looks the token up when it relays that message), and the drain callback is armed after: it makes the reply
// ready once the connection has taken the queue down to half the window.
void ServeParkable(XStore &store, ReplyWriter &writer, const std::shared_ptr<ParkedReply> &reply,
                   const std::shared_ptr<xstore::parked::ParkedReplies> &registry) {
    if (reply->run(store, writer, [&] { return writer.WindowFull(); })) return;
    reply->window = writer.Window();
    const uint64_t token = registry->Park(reply);
    writer.Park(token);
    xstore::streamflow::NoteParked();
    // Resume once the connection has taken half of what is queued, at most half the window: a reply parked because the POOL is full (little queued, a window
    // that is not) must not be resumed at once, or it would refill the queue as fast as it drains.
    reply->window->ArmDrain(std::min(xstore::streamflow::Get().window_bytes, reply->window->QueuedBytesOfThisReply()) / 2,
                            [registry, token] { registry->OnDrained(token); });
}

// Whether this request's reply parks instead of waiting: a streaming client (Request.streamOk) and flow control with a window, with park on.
bool ParksReplies(const xstore::streamflow::Config &flow, const XStore_Proto::Request &request) {
    return flow.park_replies && flow.window_bytes != 0 && request.streamok();
}

// Starts a parkable reply on this worker. `stop_frame` builds the REP of the call's type that carries a stop status; `run` is one stretch of the call
// (see ParkedReply). Its job object lives in the `run` closure: this worker's request (and arena) is gone by the time another worker resumes it.
void StartParkable(XStore &store, ReplyWriter &writer, zmq::message_t &client_id, std::function<std::string(const std::string &)> stop_frame,
                   std::function<bool(XStore &, ReplyWriter &, const std::function<bool()> &)> run,
                   const std::shared_ptr<xstore::parked::ParkedReplies> &registry) {
    const auto reply = std::make_shared<ParkedReply>();
    reply->client_id.copy(client_id);
    reply->make_stop_frame = std::move(stop_frame);
    reply->accept_codecs = writer.AcceptCodecs();
    reply->run = std::move(run);
    writer.MarkParkable();
    ServeParkable(store, writer, reply, registry);
}

// Shared by every case below: serialize a response proto and dispatch it to
// the CLIENT as the reply's only frame.
//
// SerializeWithCachedSizesToArray(), not SerializeToArray(): per
// message_lite.h, SerializeToArray() is "just a simple wrapper around
// ByteSize() and SerializeWithCachedSizes()" -- it recomputes the size
// itself before writing, redundant with the ByteSizeLong() call directly
// above it (which already walked the tree once and cached every
// submessage's size). SerializeWithCachedSizesToArray() reuses those cached
// sizes instead of recomputing them, cutting SendProto from 2 size-compute
// passes + 1 write pass down to 1 size-compute pass + 1 write pass -- safe
// as long as msg isn't mutated between the two calls, which it isn't here.
template <typename T>
void SendProto(ReplyWriter &writer, const T &msg) {
    size_t size = msg.ByteSizeLong();
    zmq::message_t reply(size);
    msg.SerializeWithCachedSizesToArray(static_cast<uint8_t*>(reply.data()));
    writer.Send(reply, true);
}

// The error reply of a request whose handler threw, for the request types that set no stop frame of their own (the one-reply aggregates, UnaryQuery
// and Freeze): a reply whose opStatus (querystatus, status) carries the error. Null for the others (they end with an empty frame, as before).
template <typename Rep>
std::string OpStatusReply(const std::string &status) {
    Rep rep;
    rep.set_opstatus(status);
    return rep.SerializeAsString();
}
// No exception text: it can carry server paths. The log line next to each catch has it.
constexpr const char *HANDLER_ERROR_STATUS =
    "[ERROR] [NETWORKING] - The request failed on the server (see the server log); any rows sent before this point are an incomplete answer";
std::function<std::string(const std::string &)> ErrorReplyFor(XStore_Proto::Request::PayloadCase payload) {
    switch (payload) {
        case XStore_Proto::Request::kUnaryquery:
            return [](const std::string &status) {
                XStore_Proto::UnaryQuery_REP rep;
                rep.set_querystatus(status);
                return rep.SerializeAsString();
            };
        case XStore_Proto::Request::kMin: return OpStatusReply<XStore_Proto::Min_REP>;
        case XStore_Proto::Request::kMax: return OpStatusReply<XStore_Proto::Max_REP>;
        case XStore_Proto::Request::kSum: return OpStatusReply<XStore_Proto::Sum_REP>;
        case XStore_Proto::Request::kAvg: return OpStatusReply<XStore_Proto::Avg_REP>;
        case XStore_Proto::Request::kVariance: return OpStatusReply<XStore_Proto::Variance_REP>;
        case XStore_Proto::Request::kStddev: return OpStatusReply<XStore_Proto::Stddev_REP>;
        case XStore_Proto::Request::kExists: return OpStatusReply<XStore_Proto::Exists_REP>;
        case XStore_Proto::Request::kOhlc: return OpStatusReply<XStore_Proto::Ohlc_REP>;
        case XStore_Proto::Request::kPercentile: return OpStatusReply<XStore_Proto::Percentile_REP>;
        case XStore_Proto::Request::kDistinctcount: return OpStatusReply<XStore_Proto::DistinctCount_REP>;
        case XStore_Proto::Request::kTopk: return OpStatusReply<XStore_Proto::TopK_REP>;
        case XStore_Proto::Request::kFreeze:
            return [](const std::string &status) {
                XStore_Proto::Freeze_REP rep;
                rep.set_status(status);
                return rep.SerializeAsString();
            };
        default: return nullptr;
    }
}
// Ends the reply of a handler that threw, with the stop frame of `payload`'s type if ErrorReplyFor has one (else the one the writer holds). Building
// the error reply allocates and can throw again (the machine is out of memory, say): the reply is then ended empty, because a request with no reply
// never frees its worker.
void FailOrFinish(ReplyWriter &writer, XStore_Proto::Request::PayloadCase payload) {
    try {
        if (auto error_reply = ErrorReplyFor(payload)) writer.SetStopFrame(std::move(error_reply));
        writer.FailWith(HANDLER_ERROR_STATUS);
    } catch (...) {
        try { writer.Finish(); } catch (...) {}
    }
}
}  // namespace

ZmqServer::ZmqServer(int num_threads) {
    this->num_threads = num_threads;
}

void ZmqServer::RequestStop() {
    ctx.shutdown();
}

bool ZmqServer::StartServer(std::string listen_addr, std::string listen_port,
                             std::optional<XStoreCurveKeyPair> curve_identity,
                             std::shared_ptr<KeyStore> curve_keystore) {
    try {
        Serve(listen_addr, listen_port, curve_identity, curve_keystore);
    } catch (const zmq::error_t &e) {
        if (e.num() != ETERM) throw;
    }
    // Sockets are closed by now. Workers see ETERM on their next recv (or on
    // the send of the reply they were computing) and leave.
    spdlog::info("[NETWORKING] - Stopping: waiting up to {}s for {} worker(s) to finish in-flight requests",
                 XStoreTunables::ZMQ_SHUTDOWN_DRAIN_TIMEOUT_S, num_threads);
    std::unique_lock<std::mutex> lock(latch_->mutex);
    const bool drained = latch_->cv.wait_for(
        lock, std::chrono::seconds(XStoreTunables::ZMQ_SHUTDOWN_DRAIN_TIMEOUT_S),
        [&] { return latch_->running == 0; });
    if (!drained) {
        spdlog::error("[NETWORKING] - {} worker(s) still busy after {}s; not safe to shut the store down",
                      latch_->running, XStoreTunables::ZMQ_SHUTDOWN_DRAIN_TIMEOUT_S);
    }
    return drained;
}

void ZmqServer::Serve(const std::string &listen_addr, const std::string &listen_port,
                      const std::optional<XStoreCurveKeyPair> &curve_identity,
                      const std::shared_ptr<KeyStore> &curve_keystore) {
    // Deliberately a runtime throw, not assert(): this project's Release
    // build defines NDEBUG (see CMakeLists.txt), which compiles an assert()
    // out, and that would make the failure mode for a caller
    // bug a silent one -- passing only one of the two params would fall
    // through to the plain NULL-mechanism bind below with no CURVE, no ZAP,
    // and nothing logged about it, i.e. an unauthenticated/unencrypted
    // socket where an authenticated/encrypted one was expected. Throwing
    // unconditionally, before any socket setup, fails loudly regardless of
    // build config instead of risking that silent security downgrade.
    if (curve_identity.has_value() != (curve_keystore != nullptr)) {
        throw std::invalid_argument(
            "ZmqServer::StartServer: curve_identity and curve_keystore must both be set, or both absent");
    }

    //  Socket to talk to CLIENTS
    zmq::socket_t client_socket(ctx, zmq::socket_type::router);
    std::string server_addr = "tcp://" + listen_addr + ":" + listen_port;

    // No queue depth cap -- 0 means "no limit" (bounded only by available
    // memory) rather than the library default of 1000 messages/socket.
    // Chosen deliberately: the goal here is maximum accepted throughput, not
    // bounded-memory backpressure: under a burst that outpaces the worker
    // pool, this queues in RAM instead of blocking/dropping at the socket.
    client_socket.set(zmq::sockopt::sndhwm, 0);
    client_socket.set(zmq::sockopt::rcvhwm, 0);
    // A reply message for a client whose connection is closed is refused (EHOSTUNREACH) instead of dropped without a word: the broker then cancels
    // that client's streamed replies (ZMQ_GoneClients.h). The send high-water mark is 0, so nothing else can make a send fail (EAGAIN).
    client_socket.set(zmq::sockopt::router_mandatory, 1);
    // A client machine that died or lost its network leaves a connection that is never closed: the kernel probes an idle connection after 60 s, every
    // 10 s, and drops it after 6 unanswered probes, so the broker finds out about it too. The probes are answered by the client's kernel.
    client_socket.set(zmq::sockopt::tcp_keepalive, 1);
    client_socket.set(zmq::sockopt::tcp_keepalive_idle, 60);
    client_socket.set(zmq::sockopt::tcp_keepalive_intvl, 10);
    client_socket.set(zmq::sockopt::tcp_keepalive_cnt, 6);
    // Bounded linger: after RequestStop() the context destructor blocks until
    // queued outgoing messages are delivered or this expires (default: forever,
    // e.g. a client that stopped reading).
    client_socket.set(zmq::sockopt::linger, 1000);

    std::unique_ptr<XStoreZapHandler> zap_handler;
    if (curve_identity && curve_keystore) {
        // ZAP must be bound before this socket binds/accepts any handshake --
        // Start() blocks briefly to guarantee that ordering (see its header).
        zap_handler = std::make_unique<XStoreZapHandler>(ctx, curve_keystore);
        zap_handler->Start();

        client_socket.set(zmq::sockopt::curve_server, true);
        client_socket.set(zmq::sockopt::curve_secretkey, curve_identity->secret_key_z85);
        // Non-empty ZAP domain is what actually makes libzmq invoke ZAP at
        // all for this socket (RFC 27) -- without it, CURVE still encrypts
        // but any client holding a valid keypair would connect regardless
        // of the allowlist.
        client_socket.set(zmq::sockopt::zap_domain, "xstore");
        spdlog::info("[NETWORKING] - CURVE enabled on client-facing socket");
    }

    // Set listenAddr & port internally
    this->server_addr = server_addr;

    client_socket.bind(server_addr);
    spdlog::info("[NETWORKING] - Listening on: {}", server_addr);

    //  Socket to talk to WORKERS (DEALERs, addressed by routing id)
    zmq::socket_t worker_socket(ctx, zmq::socket_type::router);
    worker_socket.set(zmq::sockopt::sndhwm, 0);
    worker_socket.set(zmq::sockopt::rcvhwm, 0);
    worker_socket.set(zmq::sockopt::linger, 0);
    worker_socket.bind("inproc://workers");

    // At most 75% of the workers may wait on a reply's window (xstore::streamflow); the rest stay free for small queries.
    xstore::streamflow::SetDefaultMaxWaiting(num_threads);

    //  Launch pool of WORKER threads
    const int spare_threads = SpareThreadCount(num_threads, std::getenv("XSTORE_RESERVED_THREADS"));
    {
        std::lock_guard<std::mutex> lock(latch_->mutex);
        latch_->running += num_threads + spare_threads;
    }
    for (int i = 0; i < num_threads + spare_threads; i++) {
        std::thread worker(&ZmqServer::WorkerRoutine, this, server_addr.substr(6), i);
        worker.detach();
    }
    spdlog::info("[NETWORKING] - Launched: {0:d} worker thread", num_threads);
    if (spare_threads > 0) spdlog::info("[NETWORKING] - Launched: {} spare thread(s) for when inserts are backed up", spare_threads);

    // Dispatches each request only to an idle worker (zmq::proxy's DEALER
    // round-robin queued requests behind a busy worker). Spins like the
    // workers after activity; a 0 tunable means it always blocks in poll.
    RunReadyBroker(client_socket, worker_socket, static_cast<size_t>(num_threads),
                   std::chrono::microseconds(XStoreTunables::ZMQ_ADAPTIVE_POLL_WINDOW_US),
                   HeavyRequestLimit{XStoreTunables::ZMQ_HEAVY_REQUEST_BYTES, HeavyRequestCap(num_threads)},
                   ParkSettings{parked_.get(), xstore::streamflow::Get().stall}, gone_.get(),
                   SpareLane{spare_threads > 0 ? &xstore::backpressure::stuck_inserts : nullptr, num_threads / 2 + 1,
                             XStoreTunables::ZMQ_SPARE_HELD_BYTES});
}

void ZmqServer::WorkerRoutine(std::string server_addr, int worker_index) {
    // Declared first => destroyed last: the count drops only after every
    // worker-owned socket/XStore below is gone, so StartServer's return (and
    // the context teardown after it) never races a live worker socket.
    struct ExitGuard {
        std::shared_ptr<WorkerLatch> latch;
        ~ExitGuard() {
            std::lock_guard<std::mutex> lock(latch->mutex);
            --latch->running;
            latch->cv.notify_all();
        }
    } guard{latch_};
    try {
        WorkerLoop(server_addr, worker_index);
    } catch (const zmq::error_t &e) {
        if (e.num() != ETERM) throw;  // anything else is a real bug: keep the old terminate-loudly behavior
    }
}

void ZmqServer::WorkerLoop(const std::string &server_addr, int worker_index) {
    // Instantiate XStore for each thread
    XStore my_store;

    // Each thread shares the server's ZMQ context. No queue-depth cap, same
    // reasoning as ClientSocket/WorkerSocket in StartServer.
    zmq::socket_t socket(ctx, zmq::socket_type::dealer);
    socket.set(zmq::sockopt::sndhwm, 0);
    socket.set(zmq::sockopt::rcvhwm, 0);
    socket.set(zmq::sockopt::linger, 0);
    // The broker's handle for this worker; a leading 0 byte is reserved for
    // ROUTER-generated ids.
    socket.set(zmq::sockopt::routing_id, (worker_index < num_threads ? 'w' : SPARE_ID_PREFIX) + std::to_string(worker_index));
    socket.connect("inproc://workers");
    socket.send(zmq::message_t(), zmq::send_flags::none);  // READY

    // One arena per worker thread, reused for every request via Reset()
    // rather than constructed fresh each time. Reset() keeps the arena's
    // already-allocated blocks around for the next request instead of
    // returning them to the system allocator, so steady-state traffic
    // doesn't pay for the underlying block list's malloc/free churn either
    // -- only the (much cheaper) bump-pointer allocations within it.
    // Covers BOTH the incoming Request (RangeInsert_REQ/BatchInsert_REQ
    // carry the same repeated-RowData-with-FData-columns nesting on the
    // parse side that RangeQuery/BatchQuery/UnaryQuery pay on the response
    // side) and the three response types with nested repeated fields.
    google::protobuf::Arena arena;
    // The decoded body of a compressed request (xstore_wire frame), reused for every request of this worker. A request that arrives raw
    // never touches it.
    xstore_wire::ScratchBuffer wire_scratch;

    // Reused across iterations (this function IS the per-thread loop, so a
    // plain local -- no thread_local needed) instead of fresh message_t
    // objects every request. A request is [client_id][empty][body]: the
    // client (XStore_Client.h) is a REQ socket that always sends a single
    // body frame. Frames past the body land in extra_frame and make the
    // request malformed.
    zmq::message_t client_id;
    zmq::message_t delimiter;
    zmq::message_t client_msg;
    zmq::message_t extra_frame;

    // Same adaptive-poll idea as the WAL writer's own queue wait (see
    // ZMQ_ADAPTIVE_POLL_WINDOW_US, XStore_Tunables.h): epoch (not "now") so
    // the first iteration always takes the normal blocking path.
    auto last_activity = std::chrono::steady_clock::time_point{};

    while (true) {
        // RECEIVING
        //  Wait for next request from CLIENT
        if constexpr (XStoreTunables::ZMQ_ADAPTIVE_POLL_WINDOW_US > 0) {
            auto window = std::chrono::microseconds(XStoreTunables::ZMQ_ADAPTIVE_POLL_WINDOW_US);
            if (std::chrono::steady_clock::now() - last_activity < window) {
                // Recently active: tight non-blocking spin, bypassing the
                // socket's own blocking recv entirely, so a request
                // arriving during this window is picked up without paying
                // an OS park/wake. Self-terminates the moment the window
                // lapses with nothing arriving -- falls through to the
                // blocking path on the next outer-loop iteration.
                bool got = false;
                while (!got) {
                    got = socket.recv(client_id, zmq::recv_flags::dontwait).has_value();
                    if (!got && std::chrono::steady_clock::now() - last_activity >= window) break;
                }
                if (!got) continue;
            } else {
                (void) socket.recv(client_id);
            }
        } else {
            (void) socket.recv(client_id);
        }
        last_activity = std::chrono::steady_clock::now();

        // The rest of the multipart request arrived with its first frame.
        int frame_count = 1;
        for (bool more = client_id.more(); more; ++frame_count) {
            zmq::message_t &dst = frame_count == 1 ? delimiter : (frame_count == 2 ? client_msg : extra_frame);
            (void) socket.recv(dst);
            more = dst.more();
        }
        // A resume from the broker: [token]['R'][empty body] (ZMQ_ParkedReplies.h). It ends with a message the broker takes as "worker free": the
        // reply's last chunk, a release (parked again), a stop status, or a terminator. A token nobody holds gets a terminator to a client that is not
        // there (the frontend drops it) so the worker is not left busy.
        if (frame_count == 3 && client_id.size() == sizeof(uint64_t) && delimiter.size() == 1 &&
            *delimiter.data<char>() == xstore::parked::RESUME_MARK) {
            uint64_t token = 0;
            std::memcpy(&token, client_id.data(), sizeof(token));
            bool expired = false;
            const std::shared_ptr<void> payload = parked_->Take(token, &expired);
            if (!payload) {
                spdlog::warn("[NETWORKING] - Resume of a reply nobody holds, ignoring");
                ReplyWriter(socket, client_id).Finish();
                continue;
            }
            const auto reply = std::static_pointer_cast<ParkedReply>(payload);
            ReplyWriter writer(socket, reply->client_id);
            writer.Resume(reply->window);
            writer.SetStopFrame(reply->make_stop_frame);
            writer.SetAcceptCodecs(reply->accept_codecs);
            xstore::streamflow::NoteResumed();
            try {
                if (expired) writer.StopWith("the client was not taking the reply");
                else if (reply->window->Cancelled()) writer.Finish();   // the client is gone: the rest of the scan is not done, the reply only ends
                else ServeParkable(my_store, writer, reply, parked_);
            } catch (const std::exception &e) {
                if (auto *ze = dynamic_cast<const zmq::error_t *>(&e); ze != nullptr && ze->num() == ETERM) throw;
                spdlog::error("[NETWORKING] - Resumed reply threw ({}), ending it with an error", e.what());
                FailOrFinish(writer, XStore_Proto::Request::PAYLOAD_NOT_SET);
            } catch (...) {
                spdlog::error("[NETWORKING] - Resumed reply threw a non-std exception, ending it with an error");
                FailOrFinish(writer, XStore_Proto::Request::PAYLOAD_NOT_SET);
            }
            // A worker that served a stretch of a parked reply does not busy-poll for its next request: it blocks. The busy-poll
            // (ZMQ_ADAPTIVE_POLL_WINDOW_US) pays off after a request that was short, but a resumed stretch comes after a pickup that was itself a wake-up,
            // and 32 workers busy-polling on 32 logical cores take the cores from the ones that work. Without this the last stretch of every reply
            // (a few ms to tens of ms after its pickup) spun for the rest of the 50 ms window.
            last_activity = std::chrono::steady_clock::time_point{};
            continue;
        }
        ReplyWriter writer(socket, client_id);
        writer.SetGoneClients(gone_.get());
        if (frame_count != 3 || delimiter.size() != 0) {
            spdlog::warn("[NETWORKING] - Malformed request envelope ({} frames), dropping", frame_count);
            writer.Finish();
            continue;
        }

        // Free everything the previous iteration allocated in one shot --
        // safe here because that request's response was already serialized
        // and sent by SendProto before the loop came back around.
        arena.Reset();
        wire_scratch.ShrinkIfLarge();

        // When this request's bytes were picked up: the moment a client-given-up deadline (Request.timeoutMs) is
        // measured from, below and inside BatchInsertFromWire/RangeInsertFromWire -- captured once, before either
        // path's own parsing, so parsing a huge request doesn't eat into the client's patience unnoticed.
        const auto pickup = xstore::MemoryPool::Clock::now();

        // A request is either an ordinary serialized Request or a compressed frame ([0x00][codec][raw_len][zstd]; a Request never starts with a
        // 0x00 byte). A frame is decoded into this worker's scratch buffer; everything below reads body/body_size, whichever it was. The request's
        // timeout (pickup) deliberately still counts from the moment its bytes were picked up: decoding is part of serving it.
        const char *body = client_msg.data<char>();
        size_t body_size = client_msg.size();
        if (body_size > 0 && static_cast<uint8_t>(body[0]) == xstore_wire::FRAME_MARK) {
            xstore_wire::Header header;
            xstore_wire::Status status =
                xstore_wire::ParseHeader(body, body_size, xstore::wire::Get().codecs, xstore_wire::MAX_RAW_BYTES, header);
            // A raw_len the zstd frame header contradicts is refused before raw_len bytes (up to 1 GiB) are allocated for it.
            if (status == xstore_wire::Status::kOk) status = xstore_wire::CheckContentSize(body, body_size, header);
            char *decoded = nullptr;
            if (status == xstore_wire::Status::kOk) {
                // At least 1 byte: a frame may legitimately decode to an empty message, and a fresh buffer's Reserve(0) is nullptr. An
                // allocation failure must not escape the worker (std::terminate): the frame is refused as too large.
                try {
                    decoded = wire_scratch.Reserve(std::max<size_t>(header.raw_len, 1));
                } catch (const std::bad_alloc &) {
                    status = xstore_wire::Status::kTooLarge;
                }
            }
            if (status == xstore_wire::Status::kOk) status = xstore_wire::Decompress(body, body_size, header, decoded);
            if (status != xstore_wire::Status::kOk) {
                xstore::wire::GlobalStats().frames_rejected.fetch_add(1, std::memory_order_relaxed);
                spdlog::warn("[NETWORKING] - Rejected a compressed request frame (status {}), replying empty", static_cast<int>(status));
                writer.Finish();
                continue;
            }
            auto &stats = xstore::wire::GlobalStats();
            stats.requests_compressed.fetch_add(1, std::memory_order_relaxed);
            stats.request_raw_bytes.fetch_add(header.raw_len, std::memory_order_relaxed);
            stats.request_wire_bytes.fetch_add(body_size, std::memory_order_relaxed);
            body = decoded;
            body_size = header.raw_len;
        }

        //  BatchInsert / RangeInsert are first offered to the wire path: the rows are read from the received bytes one at a time
        //  instead of being parsed into an object tree of the whole request (about 6 KB per 1.4 KB row, alive until the reply,
        //  and the parse itself is ~2x slower). It declines (nothing done) anything but a plain well-formed insert, and that
        //  request then takes the normal parse + dispatch below, which also gives the old behaviour for bad input.
        //  The first byte of a Request holding one is the tag of field 8 (BatchInsert) / 11 (RangeInsert), wire type 2.
        if (body_size > 1) {
            const uint8_t first_byte = static_cast<uint8_t>(body[0]);
            if (first_byte == 0x42 || first_byte == 0x5A) {
                bool replied = false;
                try {
                    if (first_byte == 0x42) {
                        XStore_Proto::BatchInsert_REP rep;
                        replied = my_store.BatchInsertFromWire(body, body_size, &rep, pickup);
                        if (replied) SendProto(writer, rep);
                    } else {
                        XStore_Proto::RangeInsert_REP rep;
                        replied = my_store.RangeInsertFromWire(body, body_size, &rep, pickup);
                        if (replied) SendProto(writer, rep);
                    }
                    if (replied) writer.Finish();
                } catch (const std::exception &e) {
                    if (auto *ze = dynamic_cast<const zmq::error_t *>(&e); ze != nullptr && ze->num() == ETERM) throw;
                    spdlog::error("[NETWORKING] - Request handler threw ({}), replying empty and continuing", e.what());
                    try { writer.Finish(); } catch (...) {}
                    replied = true;
                } catch (...) {
                    spdlog::error("[NETWORKING] - Request handler threw a non-std exception, replying empty and continuing");
                    try { writer.Finish(); } catch (...) {}
                    replied = true;
                }
                if (replied) continue;
            }
        }

        //  Parse the envelope once -- the oneof case (payload_case()) below
        //  is the dispatch tag, so there's no separate lightweight parse
        //  followed by a second full parse of the same bytes.
        auto *client_request = google::protobuf::Arena::Create<XStore_Proto::Request>(&arena);
        if (!client_request->ParseFromArray(body, static_cast<int>(body_size))) {
            spdlog::warn("[NETWORKING] - Failed to parse request, dropping");
            writer.Finish();
            continue;
        }
        writer.AllowStreaming(client_request->streamok());
        writer.SetAcceptCodecs(client_request->acceptcodecs() & xstore::wire::Get().codecs);
        const size_t chunk_bytes = client_request->streamok() ? StreamChunkBytes() : XStoreTunables::STREAMED_QUERY_CHUNK_SIZE_BYTES;

        // Safety net around the whole dispatch switch. Any handler below
        // that throws would otherwise unwind straight out of this worker
        // thread -- nothing above it catches, so the C++ runtime calls
        // std::terminate and the ENTIRE server process dies, taking every
        // other worker's in-flight request with it. That is not
        // hypothetical: XStore::GetOrOpenZoneMap throws std::runtime_error
        // when ZoneMapFile::Open fails, and a .CFG carrying an implausible
        // columnCount reached std::vector<ZoneMapEntry>'s std::length_error
        // on every insert (final whole-branch review, finding C2 -- that
        // particular input is now bounded in XStore::CreateDB/
        // MaybeGrowColumnCount, but bounding one known input is not the
        // same as surviving an unknown one).
        //
        // Deliberately just a net, not an error-handling redesign: log, keep
        // serving, and end the reply with ReplyWriter::FailWith -- the
        // request's stop frame carrying an [ERROR] status where it has one
        // (the streamed types, and the one-reply aggregates and UnaryQuery
        // through ErrorReplyFor), else an empty frame. Either unblocks the
        // client's REQ socket; FailWith sends nothing if the reply was
        // already complete, so the request still gets exactly one reply.
        try {
            switch (client_request->payload_case()) {
                // INFO
                case XStore_Proto::Request::kInfo: {
                    XStore_Proto::SysInfo_REP rep = my_store.InfoQuery(server_addr, num_threads);
                    rep.set_wirecodecs(xstore::wire::Get().codecs);
                    SendProto(writer, rep);
                    break;
                }

                // PING -- warmup/liveness probe, no XStore work, just the round trip
                case XStore_Proto::Request::kPing: {
                    XStore_Proto::Ping_REP rep;
                    rep.set_wirecodecs(xstore::wire::Get().codecs);
                    SendProto(writer, rep);
                    break;
                }

                // CREATE DB
                case XStore_Proto::Request::kCreatedb: {
                    const auto &req = client_request->createdb();
                    const std::vector<std::string> column_names(req.columnnames().begin(), req.columnnames().end());
                    XStore_Proto::CreateDB_REP rep = my_store.CreateDB(req.dbname(), req.timeresolution(), req.rowlength(), req.columncount(), column_names,
                                                                       xstore::layout::RowLayout::SchemaFromProto(req.schema()));
                    SendProto(writer, rep);
                    break;
                }

                // REMOVE DB
                case XStore_Proto::Request::kRemovedb: {
                    const auto &req = client_request->removedb();
                    XStore_Proto::RemoveDB_REP rep = my_store.RemoveDB(req.dbname());
                    SendProto(writer, rep);
                    break;
                }

                // REMOVE DB FILES
                case XStore_Proto::Request::kRemovedbfiles: {
                    auto *req = client_request->mutable_removedbfiles();
                    XStore_Proto::RemoveDBFiles_REP rep = my_store.RemoveDBFiles(req, req->dbname());
                    SendProto(writer, rep);
                    break;
                }

                // UNARY INSERT
                case XStore_Proto::Request::kUnaryinsert: {
                    const auto &req = client_request->unaryinsert();
                    XStore_Proto::UnaryInsert_REP rep;
                    my_store.UnaryInsert(req.timestamp(), req.data(), req.dbname(), &rep, req.durabilitymode());
                    SendProto(writer, rep);
                    break;
                }

                // UNARY QUERY
                case XStore_Proto::Request::kUnaryquery: {
                    const auto &req = client_request->unaryquery();
                    // Arena-allocated: same RowData -> repeated FData nesting as
                    // Range/BatchQuery (up to one alloc per column), and this is
                    // likely the highest-QPS RPC of all of them -- single-row
                    // point queries. Not scaled by span like RangeQuery, but
                    // paid on every call with no reuse across calls.
                    auto *rep = google::protobuf::Arena::Create<XStore_Proto::UnaryQuery_REP>(&arena);
                    my_store.UnaryQuery(req.timestamp(), req.dbname(), rep);
                    SendProto(writer, *rep);
                    break;
                }

                // UNARY DELETE
                case XStore_Proto::Request::kUnarydelete: {
                    const auto &req = client_request->unarydelete();
                    XStore_Proto::UnaryDelete_REP rep = my_store.UnaryDelete(req.timestamp(), req.dbname());
                    SendProto(writer, rep);
                    break;
                }

                // BATCH INSERT
                case XStore_Proto::Request::kBatchinsert: {
                    // Req itself is already arena-allocated (it's a field inside
                    // ClientRequest, which lives on Arena) -- BatchInsert_REQ's
                    // repeated BatchInsert_DATA, each with its own RowData ->
                    // repeated FData, was parsed straight into arena memory
                    // above with no extra work needed here.
                    auto *req = client_request->mutable_batchinsert();
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    XStore_Proto::BatchInsert_REP rep;
                    my_store.BatchInsert(req, &rep, deadline);
                    SendProto(writer, rep);
                    break;
                }

                // BATCH QUERY
                case XStore_Proto::Request::kBatchquery: {
                    // No Arena/BatchQuery_REP here -- BatchQuery shares
                    // RangeQuery's zero-object-tree encoder (same wire
                    // shape, see XStore_WireEncode.h), for the same reason: no
                    // UnaryQuery_REP/RowData/FData tree ever gets built, so
                    // there's nothing for Reset() to leave stranded as a
                    // permanent per-worker RSS floor. Multi-frame reply,
                    // reassembled transparently by the client library.
                    auto *req = client_request->mutable_batchquery();
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    writer.SetStopFrame([](const std::string &status) { XStore_Proto::BatchQuery_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); });
                    if (const xstore::streamflow::Config flow = xstore::streamflow::Get(); ParksReplies(flow, *client_request)) {
                        auto job = std::make_shared<XStore::BatchQueryJob>();
                        job->db_name = req->dbname();
                        job->timestamps.assign(req->timestamp().begin(), req->timestamp().end());   // the request's arena is reset when this worker takes the next one
                        job->sort_time = true;
                        job->chunk_size_bytes = chunk_bytes;
                        job->deadline = deadline;
                        job->streamed_reply = true;
                        const uint64_t slice_lease_bytes = XStoreTunables::PARK_RUN_LEASE_BYTES;
                        StartParkable(my_store, writer, client_id, [](const std::string &status) { XStore_Proto::BatchQuery_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); },
                                      [job, slice_lease_bytes](XStore &store, ReplyWriter &w, const std::function<bool()> &should_park) {
                                          return store.BatchQueryRun(*job, [&](std::string &&chunk, bool is_last) { w.SendChunk(std::move(chunk), is_last); },
                                                                     should_park, slice_lease_bytes) == XStore::RunState::kDone;
                                      }, parked_);
                        break;
                    }
                    my_store.BatchQuery(req, /*sort_time=*/true, chunk_bytes,
                        [&](std::string &&chunk, bool is_last) { writer.SendChunk(std::move(chunk), is_last); }, deadline, client_request->streamok());
                    break;
                }

                // BATCH DELETE
                case XStore_Proto::Request::kBatchdelete: {
                    auto *req = client_request->mutable_batchdelete();
                    XStore_Proto::BatchDelete_REP rep = my_store.BatchDelete(req);
                    SendProto(writer, rep);
                    break;
                }

                // RANGE INSERT
                case XStore_Proto::Request::kRangeinsert: {
                    // Same as BatchInsert above: RangeInsert_REQ's repeated
                    // RangeInsert_DATA -> RowData -> repeated FData tree is
                    // already arena-allocated from the ParseFromArray above --
                    // this is the actual benefit for RangeInsert, since its own
                    // response (RangeInsert_REP) is just a status string with
                    // nothing to arena.
                    auto *req = client_request->mutable_rangeinsert();   // non-const: RangeInsert sorts an unsorted request in place
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    XStore_Proto::RangeInsert_REP rep;
                    my_store.RangeInsert(req, &rep, deadline);
                    SendProto(writer, rep);
                    break;
                }

                // RANGE QUERY
                case XStore_Proto::Request::kRangequery: {
                    // No Arena/RangeQuery_REP here -- RangeQuery never
                    // builds a UnaryQuery_REP/RowData/FData tree for this
                    // response (see its declaration comment in XStore.h and the
                    // wire-encode helpers in XStore_RangeOps.cpp), which is the
                    // fix for the OOM a big single-shot range used to cause: the
                    // old path's arena tree, once built, was never freed
                    // (Reset() keeps blocks) and became this worker's permanent
                    // RSS floor. Each chunk here is sent as its own ZMQ frame
                    // (SNDMORE on all but the last), reassembled by the client
                    // library into one logical RangeQuery_REP -- transparent to
                    // whatever called RangeQuery at the API level.
                    const auto &req = client_request->rangequery();
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    writer.SetStopFrame([](const std::string &status) { XStore_Proto::RangeQuery_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); });
                    if (const xstore::streamflow::Config flow = xstore::streamflow::Get(); ParksReplies(flow, *client_request)) {
                        // Park instead of waiting when the client is slow: a run leases only its own working memory (the bytes it queues are charged to the pool as they
                        // are queued), not the whole reply and not the window.
                        auto job = std::make_shared<XStore::RangeQueryJob>();
                        job->start_epoch = req.starttime();
                        job->end_epoch = req.endtime();
                        job->db_name = req.dbname();
                        job->chunk_size_bytes = chunk_bytes;
                        job->deadline = deadline;
                        job->streamed_reply = true;
                        const uint64_t slice_lease_bytes = XStoreTunables::PARK_RUN_LEASE_BYTES;
                        StartParkable(my_store, writer, client_id, [](const std::string &status) { XStore_Proto::RangeQuery_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); },
                                      [job, slice_lease_bytes](XStore &store, ReplyWriter &w, const std::function<bool()> &should_park) {
                                          return store.RangeQueryRun(*job, [&](std::string &&chunk, bool is_last) { w.SendChunk(std::move(chunk), is_last); },
                                                                     should_park, slice_lease_bytes) == XStore::RunState::kDone;
                                      }, parked_);
                        break;
                    }
                    my_store.RangeQuery(req.starttime(), req.endtime(), req.dbname(),
                        chunk_bytes,
                        [&](std::string &&chunk, bool is_last) { writer.SendChunk(std::move(chunk), is_last); }, deadline, client_request->streamok());
                    break;
                }

                // FIND BY VALUE (categorical equality lookup)
                case XStore_Proto::Request::kFindbyvalue: {
                    const auto &req = client_request->findbyvalue();
                    writer.SetStopFrame([](const std::string &status) { XStore_Proto::FindByValue_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); });
                    if (ParksReplies(xstore::streamflow::Get(), *client_request)) {
                        auto job = std::make_shared<XStore::FindByValueJob>();
                        job->start_epoch = req.starttime();
                        job->end_epoch = req.endtime();
                        job->db_name = req.dbname();
                        job->column_idx = req.columnidx();
                        job->value = req.value();
                        job->chunk_size_bytes = chunk_bytes;
                        job->streamed_reply = true;
                        StartParkable(my_store, writer, client_id, [](const std::string &status) { XStore_Proto::FindByValue_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); },
                                      [job](XStore &store, ReplyWriter &w, const std::function<bool()> &should_park) {
                                          return store.FindByValueRun(*job, [&](std::string &&chunk, bool is_last) { w.SendChunk(std::move(chunk), is_last); },
                                                                      should_park) == XStore::RunState::kDone;
                                      }, parked_);
                        break;
                    }
                    my_store.FindByValue(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), req.value(),
                        chunk_bytes,
                        [&](std::string &&chunk, bool is_last) { writer.SendChunk(std::move(chunk), is_last); }, client_request->streamok());
                    break;
                }

                // FIND BY PATTERN (LIKE/ILIKE/REGEX) -- TEMPORARY IMPLEMENTATION (option A)
                // behind it: brute-force scan, see XStore_PatternOps.cpp.
                case XStore_Proto::Request::kFindbypattern: {
                    const auto &req = client_request->findbypattern();
                    writer.SetStopFrame([](const std::string &status) { XStore_Proto::FindByPattern_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); });
                    if (ParksReplies(xstore::streamflow::Get(), *client_request)) {
                        auto job = std::make_shared<XStore::FindByPatternJob>();
                        job->start_epoch = req.starttime();
                        job->end_epoch = req.endtime();
                        job->db_name = req.dbname();
                        job->column_idx = req.columnidx();
                        job->pattern = req.pattern();
                        job->mode = req.mode();
                        job->case_insensitive = req.caseinsensitive();
                        job->chunk_size_bytes = chunk_bytes;
                        job->streamed_reply = true;
                        StartParkable(my_store, writer, client_id, [](const std::string &status) { XStore_Proto::FindByPattern_REP rep; rep.set_querystatus(status); return rep.SerializeAsString(); },
                                      [job](XStore &store, ReplyWriter &w, const std::function<bool()> &should_park) {
                                          return store.FindByPatternRun(*job, [&](std::string &&chunk, bool is_last) { w.SendChunk(std::move(chunk), is_last); },
                                                                        should_park) == XStore::RunState::kDone;
                                      }, parked_);
                        break;
                    }
                    my_store.FindByPattern(req.starttime(), req.endtime(), req.dbname(), req.columnidx(),
                        req.pattern(), req.mode(), req.caseinsensitive(),
                        chunk_bytes,
                        [&](std::string &&chunk, bool is_last) { writer.SendChunk(std::move(chunk), is_last); }, client_request->streamok());
                    break;
                }

                // FREEZE / THAW (cold-block compression operator command)
                case XStore_Proto::Request::kFreeze: {
                    const auto &req = client_request->freeze();
                    XStore_Proto::Freeze_REP rep = my_store.FreezeDatabase(req.dbname(), req.year(), req.thaw(), req.maxblocks());
                    SendProto(writer, rep);
                    break;
                }

                // RANGE DELETE
                case XStore_Proto::Request::kRangedelete: {
                    const auto &req = client_request->rangedelete();
                    XStore_Proto::RangeDelete_REP rep = my_store.RangeDelete(req.starttime(), req.endtime(), req.dbname());
                    SendProto(writer, rep);
                    break;
                }

                // MIN AGGREGATE
                case XStore_Proto::Request::kMin: {
                    const auto &req = client_request->min();
                    XStore_Proto::Min_REP rep;
                    my_store.MinAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // MAX AGGREGATE
                case XStore_Proto::Request::kMax: {
                    const auto &req = client_request->max();
                    XStore_Proto::Max_REP rep;
                    my_store.MaxAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // SUM AGGREGATE
                case XStore_Proto::Request::kSum: {
                    const auto &req = client_request->sum();
                    XStore_Proto::Sum_REP rep;
                    my_store.SumAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // AVG AGGREGATE
                case XStore_Proto::Request::kAvg: {
                    const auto &req = client_request->avg();
                    XStore_Proto::Avg_REP rep;
                    my_store.AvgAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // VARIANCE AGGREGATE
                case XStore_Proto::Request::kVariance: {
                    const auto &req = client_request->variance();
                    XStore_Proto::Variance_REP rep;
                    my_store.VarianceAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // STDDEV AGGREGATE
                case XStore_Proto::Request::kStddev: {
                    const auto &req = client_request->stddev();
                    XStore_Proto::Stddev_REP rep;
                    my_store.StddevAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // EXISTS AGGREGATE
                case XStore_Proto::Request::kExists: {
                    const auto &req = client_request->exists();
                    XStore_Proto::Exists_REP rep;
                    my_store.ExistsAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // OHLC AGGREGATE
                case XStore_Proto::Request::kOhlc: {
                    const auto &req = client_request->ohlc();
                    XStore_Proto::Ohlc_REP rep;
                    my_store.OhlcAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep);
                    SendProto(writer, rep);
                    break;
                }

                // PERCENTILE AGGREGATE (exact)
                case XStore_Proto::Request::kPercentile: {
                    const auto &req = client_request->percentile();
                    XStore_Proto::Percentile_REP rep;
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    my_store.PercentileAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), req.percentile(), &rep, deadline);
                    SendProto(writer, rep);
                    break;
                }

                // DISTINCTCOUNT AGGREGATE (exact)
                case XStore_Proto::Request::kDistinctcount: {
                    const auto &req = client_request->distinctcount();
                    XStore_Proto::DistinctCount_REP rep;
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    my_store.DistinctCountAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), &rep, deadline);
                    SendProto(writer, rep);
                    break;
                }

                // TOPK AGGREGATE (exact; k=1 gives the mode)
                case XStore_Proto::Request::kTopk: {
                    const auto &req = client_request->topk();
                    XStore_Proto::TopK_REP rep;
                    const uint32_t timeout_ms = client_request->timeoutms();
                    const auto deadline = timeout_ms > 0 ? pickup + std::chrono::milliseconds(timeout_ms) : xstore::MemoryPool::Clock::time_point::max();
                    my_store.TopKAggregate(req.starttime(), req.endtime(), req.dbname(), req.columnidx(), req.k(), &rep, deadline);
                    SendProto(writer, rep);
                    break;
                }

                // No payload set (malformed/unrecognized request) -- reply so
                // the client's REQ socket never hangs waiting for a response
                // that will never come.
                case XStore_Proto::Request::PAYLOAD_NOT_SET:
                default: {
                    spdlog::warn("[NETWORKING] - Received request with no payload set, dropping");
                    writer.Finish();
                    break;
                }
            }
            // No-op once the handler completed its reply; otherwise the
            // request still gets its one reply.
            writer.Finish();
            if (writer.Parked()) last_activity = std::chrono::steady_clock::time_point{};   // no busy-poll after a park, see the resume branch
        } catch (const std::exception &e) {
            // Context shut down mid-request (the reply send failed): not an
            // error, unwind to WorkerRoutine.
            if (auto *ze = dynamic_cast<const zmq::error_t *>(&e); ze != nullptr && ze->num() == ETERM) throw;
            spdlog::error("[NETWORKING] - Request handler threw ({}), replying with an error and continuing", e.what());
            FailOrFinish(writer, client_request->payload_case());
        } catch (...) {
            spdlog::error("[NETWORKING] - Request handler threw a non-std exception, replying with an error and continuing");
            FailOrFinish(writer, client_request->payload_case());
        }
    }
}
