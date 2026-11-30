// Wire compression over the real ZMQ server (docs/superpowers/specs/2026-11-22-wire-compression-design.md): a compressed request is handled
// exactly like a raw one, a compressed reply decodes to the raw reply, a bad frame gets an empty reply and the server keeps serving.
#include <gtest/gtest.h>

#include <sys/resource.h>

#include <cstring>
#include <fstream>
#include <memory>
#include <random>
#include <string>
#include <vector>

#include "include/Networking/XStore_WireFrame.h"
#include "include/Networking/ZMQ_WireConfig.h"
#include "XStoreTestSupport.h"
#include "XStoreZmqTestSupport.h"

using namespace xstore_test;

namespace {

constexpr unsigned long long T0 = 1592222400ULL;   // 2020-06-15 12:00:00 UTC
constexpr size_t ROWS = 3000;

// [0x00][codec][raw_len LE][body]: a frame whose header says whatever the test wants.
std::string Handmade(uint8_t codec, uint32_t raw_len, const std::string &body) {
    std::string frame(1, '\0');
    frame.push_back(static_cast<char>(codec));
    for (int shift = 0; shift < 32; shift += 8) frame.push_back(static_cast<char>((raw_len >> shift) & 0xFF));
    return frame + body;
}

// Caps this process's address space (the server under test runs in it) at its current size plus `headroom`, so a 1 GiB allocation fails with
// std::bad_alloc instead of quietly succeeding on a big host. Restored on destruction.
class AddressSpaceCap {
 public:
  explicit AddressSpaceCap(size_t headroom) {
      if (getrlimit(RLIMIT_AS, &old_) != 0) return;
      std::ifstream status("/proc/self/status");
      std::string key;
      size_t vm_kb = 0;
      while (status >> key) {
          if (key == "VmSize:") {
              status >> vm_kb;
              break;
          }
      }
      if (vm_kb == 0) return;
      rlimit cap = old_;
      const rlim_t want = static_cast<rlim_t>(vm_kb) * 1024 + headroom;
      if (cap.rlim_cur == RLIM_INFINITY || want < cap.rlim_cur) cap.rlim_cur = want;
      ok_ = setrlimit(RLIMIT_AS, &cap) == 0;
  }
  ~AddressSpaceCap() {
      if (ok_) (void)setrlimit(RLIMIT_AS, &old_);
  }
  AddressSpaceCap(const AddressSpaceCap &) = delete;
  AddressSpaceCap &operator=(const AddressSpaceCap &) = delete;
  [[nodiscard]] bool ok() const { return ok_; }

 private:
  rlimit old_{};
  bool ok_ = false;
};

class XStoreWireTest : public ::testing::Test {
 protected:
  static ScratchDir *scratch;
  static zmq::context_t *ctx;
  static std::string server_addr;

  static void SetUpTestSuite() {
      server_addr.clear();
      scratch = new ScratchDir("xstore_wire_test");   // leaked on purpose, like the other ZMQ suites: the worker's XStore keeps its cwd
      const int port = StartZmqServerOnFreePort(1);
      if (port < 0) return;
      server_addr = "tcp://127.0.0.1:" + std::to_string(port);
      ctx = new zmq::context_t(1);
  }
  static void TearDownTestSuite() {
      delete ctx;
      ctx = nullptr;
      delete scratch;
  }

  void SetUp() override {
      ASSERT_FALSE(server_addr.empty());
      xstore::wire::Config c;
      c.min_bytes = 1;     // any chunk qualifies: the test data is small
      c.max_busy = 2.0;    // BusyFraction() is at most 1: the host's load never decides these tests
      xstore::wire::SetForTests(c);
  }
  void TearDown() override { xstore::wire::ResetForTests(); }

  zmq::socket_t Req(int timeout_ms = 5000) {
      zmq::socket_t sock(*ctx, zmq::socket_type::req);
      sock.set(zmq::sockopt::rcvtimeo, timeout_ms);
      sock.set(zmq::sockopt::linger, 0);
      sock.connect(server_addr);
      return sock;
  }

  // One request body as given (a raw message or a frame); the reply's single frame, or false on timeout.
  bool Exchange(const std::string &body, std::string &reply) {
      zmq::socket_t sock = Req();
      if (!sock.send(zmq::buffer(body), zmq::send_flags::none)) return false;
      zmq::message_t frame;
      if (!sock.recv(frame, zmq::recv_flags::none)) return false;
      reply.assign(static_cast<const char *>(frame.data()), frame.size());
      return true;
  }

  // A DEALER client: a reply sent as messages [delimiter][frame...] until the one with an empty delimiter; returns every frame, in order.
  bool Stream(const XStore_Proto::Request &request, std::vector<std::string> &frames) {
      zmq::socket_t sock(*ctx, zmq::socket_type::dealer);
      sock.set(zmq::sockopt::rcvtimeo, 10000);
      sock.set(zmq::sockopt::linger, 0);
      sock.connect(server_addr);
      const std::string payload = request.SerializeAsString();
      if (!sock.send(zmq::message_t(), zmq::send_flags::sndmore) || !sock.send(zmq::buffer(payload), zmq::send_flags::none)) return false;
      frames.clear();
      while (true) {
          zmq::message_t delimiter;
          if (!sock.recv(delimiter, zmq::recv_flags::none)) return false;
          for (bool more = delimiter.more(); more;) {
              zmq::message_t frame;
              if (!sock.recv(frame, zmq::recv_flags::none)) return false;
              more = frame.more();
              frames.emplace_back(static_cast<const char *>(frame.data()), frame.size());
          }
          if (delimiter.size() == 0) return true;
      }
  }

  // The frames with every compressed one decoded: what a client parses.
  static std::string Joined(const std::vector<std::string> &frames, size_t *framed = nullptr) {
      std::string all;
      for (const std::string &frame : frames) {
          if (!frame.empty() && static_cast<uint8_t>(frame[0]) == xstore_wire::FRAME_MARK) {
              xstore_wire::Header header;
              EXPECT_EQ(xstore_wire::ParseHeader(frame.data(), frame.size(), xstore_wire::CODEC_MASK_ZSTD, xstore_wire::MAX_RAW_BYTES, header),
                        xstore_wire::Status::kOk);
              std::string raw(header.raw_len, '\0');
              EXPECT_EQ(xstore_wire::Decompress(frame.data(), frame.size(), header, raw.data()), xstore_wire::Status::kOk);
              all += raw;
              if (framed != nullptr) ++*framed;
          } else {
              all += frame;
          }
      }
      return all;
  }

  template <typename RepT>
  RepT Call(const XStore_Proto::Request &request) {
      std::string reply;
      RepT rep;
      EXPECT_TRUE(Exchange(request.SerializeAsString(), reply));
      EXPECT_TRUE(rep.ParseFromString(reply));
      return rep;
  }

  void CreateDb(const std::string &name) {
      XStore_Proto::CreateDB_REQ create;
      create.set_rtype(XStore_Proto::CREATEDB);
      create.set_dbname(name);
      create.set_timeresolution(XStore_Proto::SECOND);
      create.set_rowlength(512);
      XStore_Proto::Request request;
      *request.mutable_createdb() = create;
      (void)Call<XStore_Proto::CreateDB_REP>(request);
  }

  // ROWS rows of compressible text, as one BatchInsert request.
  static XStore_Proto::Request BatchInsertOf(const std::string &db) {
      XStore_Proto::BatchInsert_REQ insert;
      insert.set_rtype(XStore_Proto::BATCHINSERT);
      insert.set_dbname(db);
      insert.set_durabilitymode(XStore_Proto::SYNC);
      for (size_t i = 0; i < ROWS; ++i) {
          auto *entry = insert.add_batchinsert_data();
          entry->set_timestamp(T0 + i);
          *entry->mutable_data() = MakeRow({FUInt64(i), FBytes(std::string(200, static_cast<char>('a' + i % 3)))});
      }
      XStore_Proto::Request request;
      *request.mutable_batchinsert() = insert;
      return request;
  }

  static XStore_Proto::Request RangeOf(const std::string &db) {
      XStore_Proto::RangeQuery_REQ range;
      range.set_rtype(XStore_Proto::RANGEQUERY);
      range.set_dbname(db);
      range.set_starttime(T0);
      range.set_endtime(T0 + ROWS - 1);
      XStore_Proto::Request request;
      *request.mutable_rangequery() = range;
      return request;
  }

  static std::string FramedOf(const std::string &raw) {
      std::string frame(xstore_wire::FrameBound(raw.size()), '\0');
      frame.resize(xstore_wire::Compress(raw.data(), raw.size(), 1, frame.data(), frame.size()));
      return frame;
  }

  // The rows of a database, each entry serialized, in order.
  std::vector<std::string> RowsOf(const std::string &db) {
      const auto rep = Call<XStore_Proto::RangeQuery_REP>(RangeOf(db));
      std::vector<std::string> rows;
      for (const auto &entry : rep.queryresponse()) rows.push_back(entry.SerializeAsString());
      return rows;
  }
};

ScratchDir *XStoreWireTest::scratch = nullptr;
zmq::context_t *XStoreWireTest::ctx = nullptr;
std::string XStoreWireTest::server_addr;

TEST_F(XStoreWireTest, PingAndInfoAdvertiseTheServersCodecs) {
    XStore_Proto::Request ping;
    ping.mutable_ping()->set_rtype(XStore_Proto::PING);
    EXPECT_EQ(Call<XStore_Proto::Ping_REP>(ping).wirecodecs(), xstore_wire::CODEC_MASK_ZSTD);

    XStore_Proto::Request info;
    info.mutable_info()->set_rtype(XStore_Proto::INFO);
    EXPECT_EQ(Call<XStore_Proto::SysInfo_REP>(info).wirecodecs(), xstore_wire::CODEC_MASK_ZSTD);

    xstore::wire::Config off;
    off.codecs = 0;
    xstore::wire::SetForTests(off);
    EXPECT_EQ(Call<XStore_Proto::Ping_REP>(ping).wirecodecs(), 0u) << "a server with wire compression off advertises nothing";
}

TEST_F(XStoreWireTest, ACompressedBatchInsertStoresTheSameRowsAsARawOne) {
    CreateDb("WIRE_RAW");
    CreateDb("WIRE_FRAMED");
    const std::string raw_body = BatchInsertOf("WIRE_RAW").SerializeAsString();
    const std::string framed_body = FramedOf(BatchInsertOf("WIRE_FRAMED").SerializeAsString());
    ASSERT_FALSE(framed_body.empty());
    ASSERT_EQ(static_cast<uint8_t>(framed_body[0]), 0u);
    ASSERT_LT(framed_body.size(), raw_body.size() / 2) << "the test rows must really compress";

    const auto before = xstore::wire::GlobalStats().requests_compressed.load();
    std::string reply;
    ASSERT_TRUE(Exchange(raw_body, reply));
    XStore_Proto::BatchInsert_REP raw_rep;
    ASSERT_TRUE(raw_rep.ParseFromString(reply));
    ASSERT_TRUE(Exchange(framed_body, reply));
    XStore_Proto::BatchInsert_REP framed_rep;
    ASSERT_TRUE(framed_rep.ParseFromString(reply));

    std::string expected_status = raw_rep.insertstatus();   // the status names the database: compare it with the other name swapped in
    if (const size_t at = expected_status.find("WIRE_RAW"); at != std::string::npos) expected_status.replace(at, 8, "WIRE_FRAMED");
    EXPECT_EQ(framed_rep.insertstatus(), expected_status);
    EXPECT_EQ(xstore::wire::GlobalStats().requests_compressed.load(), before + 1);
    EXPECT_GT(xstore::wire::GlobalStats().request_raw_bytes.load(), xstore::wire::GlobalStats().request_wire_bytes.load());
    const std::vector<std::string> raw_rows = RowsOf("WIRE_RAW"), framed_rows = RowsOf("WIRE_FRAMED");
    ASSERT_EQ(raw_rows.size(), ROWS);
    EXPECT_EQ(framed_rows, raw_rows);
}

TEST_F(XStoreWireTest, BadFramesGetAnEmptyReplyAndTheServerKeepsServing) {
    const std::string good = FramedOf(BatchInsertOf("WIRE_BAD").SerializeAsString());
    ASSERT_FALSE(good.empty());
    const std::string payload = good.substr(xstore_wire::FRAME_HEADER_BYTES);
    const uint32_t real_len = static_cast<uint32_t>(BatchInsertOf("WIRE_BAD").ByteSizeLong());
    const std::vector<std::string> bad = {
        Handmade(5, real_len, payload),                       // unknown codec
        Handmade(xstore_wire::CODEC_ZSTD, 0xFFFFFFFFu, payload),  // over the 1 GiB limit: refused before any allocation
        Handmade(xstore_wire::CODEC_ZSTD, real_len + 7, payload),  // raw_len lies: bigger than the real size
        Handmade(xstore_wire::CODEC_ZSTD, real_len - 7, payload),  // raw_len lies: smaller than the real size
        good.substr(0, good.size() / 2),                      // truncated payload
        std::string(3, '\0'),                                 // a header cut short
    };
    const auto before = xstore::wire::GlobalStats().frames_rejected.load();
    for (const std::string &frame : bad) {
        std::string reply;
        ASSERT_TRUE(Exchange(frame, reply)) << "a bad frame must still be answered";
        EXPECT_TRUE(reply.empty());
    }
    EXPECT_EQ(xstore::wire::GlobalStats().frames_rejected.load(), before + bad.size());

    XStore_Proto::Request ping;
    ping.mutable_ping()->set_rtype(XStore_Proto::PING);
    EXPECT_EQ(Call<XStore_Proto::Ping_REP>(ping).wirecodecs(), xstore_wire::CODEC_MASK_ZSTD) << "the worker still serves";
}

// raw_len = 1 GiB (the most a frame may claim) with no real payload behind it: refused from the zstd frame header, before anything is allocated.
// The address-space cap turns "allocated 1 GiB" into a std::bad_alloc in the worker, so a server that allocated first would not get here intact.
TEST_F(XStoreWireTest, AFrameClaimingAGigabyteIsRefusedBeforeAllocating) {
    const auto max_len = static_cast<uint32_t>(xstore_wire::MAX_RAW_BYTES);
    const std::vector<std::string> bad = {
        Handmade(xstore_wire::CODEC_ZSTD, max_len, ""),                       // no payload at all
        Handmade(xstore_wire::CODEC_ZSTD, max_len, std::string(64, '\x5A')),  // garbage, not a zstd frame
    };
    const auto before = xstore::wire::GlobalStats().frames_rejected.load();
    {
        AddressSpaceCap cap(size_t{256} << 20);
        ASSERT_TRUE(cap.ok());
        for (const std::string &frame : bad) {
            std::string reply;
            ASSERT_TRUE(Exchange(frame, reply)) << "a bad frame must still be answered";
            EXPECT_TRUE(reply.empty());
        }
    }
    EXPECT_EQ(xstore::wire::GlobalStats().frames_rejected.load(), before + bad.size());

    XStore_Proto::Request ping;
    ping.mutable_ping()->set_rtype(XStore_Proto::PING);
    EXPECT_EQ(Call<XStore_Proto::Ping_REP>(ping).wirecodecs(), xstore_wire::CODEC_MASK_ZSTD) << "the worker still serves";
}

// A frame whose zstd payload does not declare its size passes the header check, so raw_len = 1 GiB reaches the allocation: when that fails, the
// frame is rejected like any other bad frame and the worker keeps serving (it used to escape the worker as std::bad_alloc: std::terminate).
TEST_F(XStoreWireTest, AnAllocationFailureForAFrameIsARejectNotACrash) {
#if defined(__SANITIZE_ADDRESS__) || defined(__SANITIZE_THREAD__)
    GTEST_SKIP() << "a sanitizer allocator aborts on an address-space failure instead of throwing std::bad_alloc";
#endif
    const std::string raw(1 << 16, 'x');
    std::unique_ptr<ZSTD_CCtx, xstore_wire::detail::CCtxFree> cctx(ZSTD_createCCtx());
    ASSERT_EQ(ZSTD_isError(ZSTD_CCtx_setParameter(cctx.get(), ZSTD_c_contentSizeFlag, 0)), 0u);
    std::string payload(ZSTD_compressBound(raw.size()), '\0');
    const size_t n = ZSTD_compress2(cctx.get(), payload.data(), payload.size(), raw.data(), raw.size());
    ASSERT_EQ(ZSTD_isError(n), 0u);
    payload.resize(n);

    const auto before = xstore::wire::GlobalStats().frames_rejected.load();
    {
        AddressSpaceCap cap(size_t{256} << 20);
        ASSERT_TRUE(cap.ok());
        std::string reply;
        ASSERT_TRUE(Exchange(Handmade(xstore_wire::CODEC_ZSTD, static_cast<uint32_t>(xstore_wire::MAX_RAW_BYTES), payload), reply));
        EXPECT_TRUE(reply.empty());
    }
    EXPECT_EQ(xstore::wire::GlobalStats().frames_rejected.load(), before + 1);

    XStore_Proto::Request ping;
    ping.mutable_ping()->set_rtype(XStore_Proto::PING);
    EXPECT_EQ(Call<XStore_Proto::Ping_REP>(ping).wirecodecs(), xstore_wire::CODEC_MASK_ZSTD) << "the worker still serves";
}

// A compressed request that is not an insert takes the normal ParseFromArray + dispatch path (not the BatchInsert wire fast path): the same reply
// as the raw request.
TEST_F(XStoreWireTest, ACompressedQueryTakesTheParsePathAndGetsTheSameReplyAsARawOne) {
    CreateDb("WIRE_QUERY");
    std::string reply;
    ASSERT_TRUE(Exchange(BatchInsertOf("WIRE_QUERY").SerializeAsString(), reply));

    XStore_Proto::Request request;
    auto *query = request.mutable_batchquery();
    query->set_rtype(XStore_Proto::BATCHQUERY);
    query->set_dbname("WIRE_QUERY");
    for (size_t i = 0; i < 14000; ++i) query->add_timestamp(T0 + i % ROWS);
    const std::string raw_body = request.SerializeAsString();
    ASSERT_GE(raw_body.size(), size_t{64} << 10);
    ASSERT_NE(static_cast<uint8_t>(raw_body[0]), 0x42u) << "not the BatchInsert fast path";
    ASSERT_NE(static_cast<uint8_t>(raw_body[0]), 0x5Au) << "not the RangeInsert fast path";
    const std::string framed_body = FramedOf(raw_body);
    ASSERT_FALSE(framed_body.empty());
    ASSERT_LT(framed_body.size(), raw_body.size() / 2);

    std::string raw_reply, framed_reply;
    ASSERT_TRUE(Exchange(raw_body, raw_reply));
    const auto before = xstore::wire::GlobalStats().requests_compressed.load();
    ASSERT_TRUE(Exchange(framed_body, framed_reply));
    EXPECT_EQ(xstore::wire::GlobalStats().requests_compressed.load(), before + 1);

    XStore_Proto::BatchQuery_REP rep;
    ASSERT_TRUE(rep.ParseFromString(framed_reply));
    EXPECT_GT(rep.queryresponse_size(), 0);
    EXPECT_EQ(framed_reply, raw_reply);
}

TEST_F(XStoreWireTest, AServerWithWireCompressionOffRefusesFramesInsteadOfGuessing) {
    CreateDb("WIRE_OFF");
    xstore::wire::Config off;
    off.codecs = 0;
    xstore::wire::SetForTests(off);
    const auto before = xstore::wire::GlobalStats().frames_rejected.load();
    std::string reply;
    ASSERT_TRUE(Exchange(FramedOf(BatchInsertOf("WIRE_OFF").SerializeAsString()), reply));
    EXPECT_TRUE(reply.empty());
    EXPECT_EQ(xstore::wire::GlobalStats().frames_rejected.load(), before + 1);
}

TEST_F(XStoreWireTest, AStreamedReplyIsCompressedOnlyWhenTheClientAcceptsIt) {
    CreateDb("WIRE_REPLY");
    std::string reply;
    ASSERT_TRUE(Exchange(BatchInsertOf("WIRE_REPLY").SerializeAsString(), reply));

    XStore_Proto::Request plain = RangeOf("WIRE_REPLY");
    plain.set_streamok(true);
    std::vector<std::string> plain_frames;
    ASSERT_TRUE(Stream(plain, plain_frames));
    size_t framed = 0;
    const std::string plain_bytes = Joined(plain_frames, &framed);
    EXPECT_EQ(framed, 0u) << "no acceptCodecs: never compressed";
    ASSERT_GT(plain_bytes.size(), 100000u);

    XStore_Proto::Request accepting = plain;
    accepting.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);
    const auto before = xstore::wire::GlobalStats().replies_compressed.load();
    std::vector<std::string> framed_frames;
    ASSERT_TRUE(Stream(accepting, framed_frames));
    framed = 0;
    const std::string decoded = Joined(framed_frames, &framed);
    EXPECT_GE(framed, 1u);
    EXPECT_EQ(decoded, plain_bytes) << "the decoded reply is the raw reply";
    EXPECT_EQ(xstore::wire::GlobalStats().replies_compressed.load(), before + framed);
    size_t wire = 0;
    for (const std::string &frame : framed_frames) wire += frame.size();
    EXPECT_LT(wire, plain_bytes.size() / 2) << "the rows compress";
}

TEST_F(XStoreWireTest, AClientThatDoesNotStreamIsNeverSentFrames) {
    CreateDb("WIRE_NOSTREAM");
    std::string reply;
    ASSERT_TRUE(Exchange(BatchInsertOf("WIRE_NOSTREAM").SerializeAsString(), reply));
    XStore_Proto::Request request = RangeOf("WIRE_NOSTREAM");
    request.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);   // streamOk NOT set: a REQ client reading one multipart reply
    zmq::socket_t sock = Req(10000);
    const std::string payload = request.SerializeAsString();
    ASSERT_TRUE(sock.send(zmq::buffer(payload), zmq::send_flags::none));
    while (true) {
        zmq::message_t frame;
        ASSERT_TRUE(sock.recv(frame, zmq::recv_flags::none));
        if (frame.size() != 0) {
            EXPECT_NE(*frame.data<uint8_t>(), xstore_wire::FRAME_MARK) << "a frame reached a client that cannot inflate it";
        }
        if (!frame.more()) break;
    }
}

TEST_F(XStoreWireTest, ABusyServerSendsTheReplyRawWhateverTheClientAccepts) {
    CreateDb("WIRE_BUSY");
    std::string reply;
    ASSERT_TRUE(Exchange(BatchInsertOf("WIRE_BUSY").SerializeAsString(), reply));
    xstore::wire::Config busy;
    busy.min_bytes = 1;
    busy.max_busy = -1.0;   // BusyFraction() is never below -1: always "busy"
    xstore::wire::SetForTests(busy);

    XStore_Proto::Request request = RangeOf("WIRE_BUSY");
    request.set_streamok(true);
    request.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);
    std::vector<std::string> frames;
    ASSERT_TRUE(Stream(request, frames));
    size_t framed = 0;
    (void)Joined(frames, &framed);
    EXPECT_EQ(framed, 0u);
}

TEST_F(XStoreWireTest, ASmallChunkIsNotCompressed) {
    CreateDb("WIRE_SMALL");
    std::string reply;
    ASSERT_TRUE(Exchange(BatchInsertOf("WIRE_SMALL").SerializeAsString(), reply));
    xstore::wire::Config high;
    high.min_bytes = size_t{1} << 30;   // no chunk of this test reaches it
    high.max_busy = 2.0;
    xstore::wire::SetForTests(high);

    XStore_Proto::Request request = RangeOf("WIRE_SMALL");
    request.set_streamok(true);
    request.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);
    std::vector<std::string> frames;
    ASSERT_TRUE(Stream(request, frames));
    size_t framed = 0;
    (void)Joined(frames, &framed);
    EXPECT_EQ(framed, 0u);
}

// The default wire_compress_min_bytes (64 KiB), not the fixture's 1: a reply chunk under it goes raw without even trying, one over it is a frame.
TEST_F(XStoreWireTest, TheDefaultThresholdCompressesOnlyChunksOfAtLeast64KiB) {
    CreateDb("WIRE_DEFAULT_MIN");
    std::string reply;
    ASSERT_TRUE(Exchange(BatchInsertOf("WIRE_DEFAULT_MIN").SerializeAsString(), reply));
    xstore::wire::Config defaults;   // min_bytes = MIN_COMPRESS_BYTES
    defaults.max_busy = 2.0;
    xstore::wire::SetForTests(defaults);
    ASSERT_EQ(xstore::wire::Get().min_bytes, xstore_wire::MIN_COMPRESS_BYTES);
    const xstore::wire::Stats &stats = xstore::wire::GlobalStats();

    XStore_Proto::Request small = RangeOf("WIRE_DEFAULT_MIN");
    small.mutable_rangequery()->set_endtime(T0 + 49);   // 50 rows, about 11 KB: one chunk under 64 KiB
    small.set_streamok(true);
    small.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);
    const auto tried_before = stats.replies_compressed.load() + stats.replies_sent_raw_incompressible.load() + stats.reply_compress_errors.load();
    std::vector<std::string> frames;
    ASSERT_TRUE(Stream(small, frames));
    size_t framed = 0;
    const std::string small_bytes = Joined(frames, &framed);
    EXPECT_GT(small_bytes.size(), 1000u);
    EXPECT_LT(small_bytes.size(), xstore_wire::MIN_COMPRESS_BYTES);
    EXPECT_EQ(framed, 0u);
    EXPECT_EQ(stats.replies_compressed.load() + stats.replies_sent_raw_incompressible.load() + stats.reply_compress_errors.load(), tried_before)
        << "a chunk under the threshold is not even tried";

    XStore_Proto::Request all = RangeOf("WIRE_DEFAULT_MIN");
    all.set_streamok(true);
    all.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);
    ASSERT_TRUE(Stream(all, frames));
    framed = 0;
    (void)Joined(frames, &framed);
    EXPECT_GE(framed, 1u);
    for (const std::string &frame : frames) {
        if (frame.empty() || static_cast<uint8_t>(frame[0]) != xstore_wire::FRAME_MARK) continue;
        xstore_wire::Header header;
        ASSERT_EQ(xstore_wire::ParseHeader(frame.data(), frame.size(), xstore_wire::CODEC_MASK_ZSTD, xstore_wire::MAX_RAW_BYTES, header), xstore_wire::Status::kOk);
        EXPECT_GE(header.raw_len, xstore_wire::MIN_COMPRESS_BYTES) << "only a chunk of at least 64 KiB is a frame";
    }
}

// The 90 % rule on the server: a chunk of random bytes qualifies but does not shrink, so it goes raw and is counted as incompressible (not as an error).
TEST_F(XStoreWireTest, AnIncompressibleChunkGoesRawAndIsCounted) {
    CreateDb("WIRE_RANDOM");
    XStore_Proto::Request insert = BatchInsertOf("WIRE_RANDOM");
    std::mt19937 gen(11);
    for (auto &entry : *insert.mutable_batchinsert()->mutable_batchinsert_data()) {
        std::string bytes(400, '\0');
        for (char &c : bytes) c = static_cast<char>(gen());
        *entry.mutable_data() = MakeRow({FUInt64(entry.timestamp()), FBytes(bytes)});
    }
    std::string reply;
    ASSERT_TRUE(Exchange(insert.SerializeAsString(), reply));

    XStore_Proto::Request plain = RangeOf("WIRE_RANDOM");
    plain.set_streamok(true);
    std::vector<std::string> plain_frames;
    ASSERT_TRUE(Stream(plain, plain_frames));
    const std::string plain_bytes = Joined(plain_frames);
    ASSERT_GT(plain_bytes.size(), 1000000u);

    XStore_Proto::Request accepting = plain;
    accepting.set_acceptcodecs(xstore_wire::CODEC_MASK_ZSTD);
    const xstore::wire::Stats &stats = xstore::wire::GlobalStats();
    const auto incompressible_before = stats.replies_sent_raw_incompressible.load();
    const auto errors_before = stats.reply_compress_errors.load();
    const auto compressed_before = stats.replies_compressed.load();
    std::vector<std::string> frames;
    ASSERT_TRUE(Stream(accepting, frames));
    size_t framed = 0;
    EXPECT_EQ(Joined(frames, &framed), plain_bytes);
    EXPECT_EQ(framed, 0u);
    EXPECT_EQ(stats.replies_compressed.load(), compressed_before);
    EXPECT_GE(stats.replies_sent_raw_incompressible.load(), incompressible_before + 1);
    EXPECT_EQ(stats.reply_compress_errors.load(), errors_before);
}

}  // namespace
