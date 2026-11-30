// The client side of wire compression (XStore_Client.h): a bulk request goes as a frame only when the policy is on and the server advertised
// zstd; a compressed reply is decoded as it is received; a bad frame fails the call and leaves the client usable.
#include <gtest/gtest.h>

#include <atomic>
#include <string>
#include <vector>

#include "XStore_Client.h"
#include "XStoreClientTestServer.h"

namespace {
using xstore_test_client::AnsweringServer;
using Rows = std::vector<std::pair<uint64_t, XStore_Proto::RowData>>;

constexpr size_t K_ROWS = 4000;

Rows CompressibleRows() {
    Rows rows;
    for (size_t i = 0; i < K_ROWS; ++i) {
        XStore_Proto::RowData row;
        row.add_fielddata()->set_uint64data(i);
        row.add_fielddata()->set_bytesdata(std::string(200, static_cast<char>('a' + i % 3)));
        rows.emplace_back(1000 + i, std::move(row));
    }
    return rows;
}

std::string PingReply(uint32_t codecs) {
    XStore_Proto::Ping_REP rep;
    rep.set_wirecodecs(codecs);
    return rep.SerializeAsString();
}

XStore_Proto::RangeQuery_REP RangeReply(uint64_t first, uint64_t last) {
    XStore_Proto::RangeQuery_REP rep;
    for (uint64_t i = first; i <= last; ++i) {
        auto *entry = rep.add_queryresponse();
        entry->set_timestamp(i);
        entry->mutable_data()->add_fielddata()->set_bytesdata(std::string(200, static_cast<char>('a' + i % 3)));
    }
    return rep;
}

XStore_Proto::RangeQuery_REP BigRangeReply() { return RangeReply(0, K_ROWS - 1); }

std::string Framed(const std::string &raw) {
    std::string frame(xstore_wire::FrameBound(raw.size()), '\0');
    frame.resize(xstore_wire::Compress(raw.data(), raw.size(), 1, frame.data(), frame.size()));
    return frame;
}

TEST(ClientWireTest, ADefaultClientSendsRawAndNeverPings) {
    AnsweringServer server(1, [](size_t, const XStore_Proto::Request &) { return XStore_Proto::BatchInsert_REP().SerializeAsString(); });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOff);   // whatever XSTORE_COMPRESSION says in this environment
    (void)client.BatchInsert("ANY", CompressibleRows());
    ASSERT_EQ(server.requests().size(), 1u);
    EXPECT_EQ(server.requests()[0].payload_case(), XStore_Proto::Request::kBatchinsert);
    EXPECT_EQ(server.compressed(), std::vector<bool>{false});
    EXPECT_EQ(client.WireStatsSnapshot().requests_compressed, 0u);
}

TEST(ClientWireTest, ABulkRequestIsCompressedWhenTheServerAdvertisedZstd) {
    AnsweringServer server(2, [](size_t, const XStore_Proto::Request &request) {
        return request.payload_case() == XStore_Proto::Request::kPing ? PingReply(xstore_wire::CODEC_MASK_ZSTD)
                                                                       : XStore_Proto::BatchInsert_REP().SerializeAsString();
    });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOn);
    (void)client.BatchInsert("ANY", CompressibleRows());
    const auto requests = server.requests();
    ASSERT_EQ(requests.size(), 2u) << "one ping to learn the codecs, then the insert";
    EXPECT_EQ(requests[0].payload_case(), XStore_Proto::Request::kPing);
    EXPECT_EQ(requests[1].payload_case(), XStore_Proto::Request::kBatchinsert);
    EXPECT_EQ(requests[1].batchinsert().batchinsert_data_size(), static_cast<int>(K_ROWS)) << "the server saw the whole request after decoding";
    EXPECT_EQ(server.compressed(), (std::vector<bool>{false, true}));
    const xstore_client::WireStats stats = client.WireStatsSnapshot();
    EXPECT_EQ(stats.requests_compressed, 1u);
    EXPECT_LT(stats.request_wire_bytes * 2, stats.request_raw_bytes);
}

TEST(ClientWireTest, AServerThatAdvertisesNothingGetsARawRequest) {
    AnsweringServer server(2, [](size_t, const XStore_Proto::Request &request) {
        return request.payload_case() == XStore_Proto::Request::kPing ? PingReply(0) : XStore_Proto::BatchInsert_REP().SerializeAsString();
    });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOn);
    (void)client.BatchInsert("ANY", CompressibleRows());
    EXPECT_EQ(server.compressed(), (std::vector<bool>{false, false}));
}

TEST(ClientWireTest, ASmallRequestIsNeverCompressed) {
    AnsweringServer server(2, [](size_t, const XStore_Proto::Request &request) {
        return request.payload_case() == XStore_Proto::Request::kPing ? PingReply(xstore_wire::CODEC_MASK_ZSTD)
                                                                       : XStore_Proto::BatchInsert_REP().SerializeAsString();
    });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/true);   // the warmup ping teaches the codecs
    client.SetCompression(xstore_client::Compression::kOn);
    const Rows all = CompressibleRows();
    const Rows few(all.begin(), all.begin() + 10);
    (void)client.BatchInsert("ANY", few);
    EXPECT_EQ(server.compressed(), (std::vector<bool>{false, false}));
}

TEST(ClientWireTest, ACompressedReplyIsDecodedAndAcceptCodecsIsSent) {
    const XStore_Proto::RangeQuery_REP source = BigRangeReply();
    AnsweringServer server(2, [&](size_t, const XStore_Proto::Request &request) {
        if (request.payload_case() == XStore_Proto::Request::kPing) return PingReply(xstore_wire::CODEC_MASK_ZSTD);
        return Framed(source.SerializeAsString());
    });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOn);
    const auto reply = client.RangeQuery(0, K_ROWS, "ANY");
    EXPECT_EQ(reply->SerializeAsString(), source.SerializeAsString());
    const auto requests = server.requests();
    ASSERT_EQ(requests.size(), 2u);
    EXPECT_EQ(requests[1].acceptcodecs(), xstore_wire::CODEC_MASK_ZSTD);
    EXPECT_TRUE(requests[1].streamok());
    EXPECT_EQ(client.WireStatsSnapshot().replies_compressed, 1u);
}

TEST(ClientWireTest, ACompressionOffClientNeverAsksForCompressedReplies) {
    AnsweringServer server(1, [&](size_t, const XStore_Proto::Request &) { return BigRangeReply().SerializeAsString(); });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOff);
    (void)client.RangeQuery(0, K_ROWS, "ANY");
    ASSERT_EQ(server.requests().size(), 1u);
    EXPECT_EQ(server.requests()[0].acceptcodecs(), 0u);
}

TEST(ClientWireTest, ABadReplyFrameFailsTheCallAndTheClientStillWorks) {
    const XStore_Proto::RangeQuery_REP source = BigRangeReply();
    const std::string good = Framed(source.SerializeAsString());
    ASSERT_GT(good.size(), 100u);
    std::string lies_about_size = good;
    lies_about_size[3] ^= 0x7F;   // raw_len no longer matches the payload
    std::string huge = good;
    for (int k = 2; k < 6; ++k) huge[k] = '\xFF';   // raw_len 4 GiB - 1: over MAX_RAW_BYTES, refused before anything is allocated
    std::string corrupt = good;
    corrupt[good.size() / 2] ^= 0x55;   // the payload itself
    const std::string cut = good.substr(0, 4);   // shorter than the frame header
    const std::vector<std::string> bad{lies_about_size, huge, corrupt, cut};
    std::atomic<size_t> range_calls{0};
    AnsweringServer server(1 + 2 * bad.size(), [&](size_t, const XStore_Proto::Request &request) {
        if (request.payload_case() == XStore_Proto::Request::kPing) return PingReply(xstore_wire::CODEC_MASK_ZSTD);
        const size_t n = range_calls++;
        return n % 2 == 0 ? bad[n / 2] : source.SerializeAsString();
    });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOn);
    for (size_t i = 0; i < bad.size(); ++i) {
        EXPECT_THROW((void)client.RangeQuery(0, K_ROWS, "ANY"), std::runtime_error) << "bad frame " << i;
        EXPECT_EQ(client.RangeQuery(0, K_ROWS, "ANY")->queryresponse_size(), static_cast<int>(K_ROWS)) << "a fresh stream socket after bad frame " << i;
    }
}

TEST(ClientWireTest, APrefetchingWindowReaderUsesTheSameCompression) {
    AnsweringServer server(1000, [](size_t, const XStore_Proto::Request &request) {
        if (request.payload_case() == XStore_Proto::Request::kPing) return PingReply(xstore_wire::CODEC_MASK_ZSTD);
        return Framed(RangeReply(request.rangequery().starttime(), request.rangequery().endtime()).SerializeAsString());
    });
    XStoreClient client("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOn);
    xstore_client::WindowOptions options;
    options.window_bytes = 11600;   // with 100-byte rows (+16): 100 timestamps a window
    options.prefetch = true;
    options.row_length = 100;
    std::vector<uint64_t> seen;
    const uint64_t rows = client.RangeQueryEach(0, 999, "ANY", [&](const XStore_Proto::RangeQuery_REP &window) {
        for (const auto &row : window.queryresponse()) seen.push_back(row.timestamp());
    }, options);
    EXPECT_EQ(rows, 1000u);
    ASSERT_EQ(seen.size(), 1000u);
    for (uint64_t i = 0; i < seen.size(); ++i) ASSERT_EQ(seen[i], i);
    size_t ranges = 0;
    for (const XStore_Proto::Request &request : server.requests()) {
        if (request.payload_case() != XStore_Proto::Request::kRangequery) continue;
        ++ranges;
        EXPECT_EQ(request.acceptcodecs(), xstore_wire::CODEC_MASK_ZSTD) << "window from " << request.rangequery().starttime();
    }
    EXPECT_EQ(ranges, 10u);
    EXPECT_EQ(client.WireStatsSnapshot().replies_compressed, 10u) << "the windows the prefetch helper fetched count too";
    size_t pings = 0;
    for (const XStore_Proto::Request &request : server.requests()) {
        if (request.payload_case() == XStore_Proto::Request::kPing) ++pings;
    }
    EXPECT_EQ(pings, 1u) << "the helper reuses the codecs its owner learned";
}

// Reconnect may reach another server: the codecs learned from the first one are forgotten, so a server without zstd gets a raw request.
TEST(ClientWireTest, AReconnectLearnsTheNewServersCodecs) {
    auto answer = [](uint32_t codecs) {
        return [codecs](size_t, const XStore_Proto::Request &request) {
            return request.payload_case() == XStore_Proto::Request::kPing ? PingReply(codecs) : XStore_Proto::BatchInsert_REP().SerializeAsString();
        };
    };
    AnsweringServer zstd_server(2, answer(xstore_wire::CODEC_MASK_ZSTD));
    AnsweringServer plain_server(2, answer(0));
    XStoreClient client("127.0.0.1", zstd_server.port(), 5000, /*warmup_on_init=*/false);
    client.SetCompression(xstore_client::Compression::kOn);
    (void)client.BatchInsert("ANY", CompressibleRows());
    EXPECT_EQ(zstd_server.compressed(), (std::vector<bool>{false, true})) << "the first server's codecs were learned and used";
    client.Reconnect("127.0.0.1", plain_server.port(), 5000, /*warmup_on_init=*/false);
    (void)client.BatchInsert("ANY", CompressibleRows());
    const auto requests = plain_server.requests();
    ASSERT_EQ(requests.size(), 2u) << "a ping to learn the new server's codecs, then the insert";
    EXPECT_EQ(requests[0].payload_case(), XStore_Proto::Request::kPing);
    EXPECT_EQ(plain_server.compressed(), (std::vector<bool>{false, false}));
}

TEST(ClientWireTest, AServerThatAdvertisesNothingIsNotAskedForCompressedReplies) {
    std::vector<std::string> range_bytes;
    AnsweringServer server(3, [](size_t, const XStore_Proto::Request &request) {
        return request.payload_case() == XStore_Proto::Request::kPing ? PingReply(0) : BigRangeReply().SerializeAsString();
    });
    XStoreClient on("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    on.SetCompression(xstore_client::Compression::kOn);
    XStoreClient off("127.0.0.1", server.port(), 5000, /*warmup_on_init=*/false);
    off.SetCompression(xstore_client::Compression::kOff);
    EXPECT_EQ(on.RangeQuery(0, K_ROWS, "ANY")->queryresponse_size(), static_cast<int>(K_ROWS));
    EXPECT_EQ(off.RangeQuery(0, K_ROWS, "ANY")->queryresponse_size(), static_cast<int>(K_ROWS));
    for (const XStore_Proto::Request &request : server.requests()) {
        if (request.payload_case() == XStore_Proto::Request::kRangequery) range_bytes.push_back(request.SerializeAsString());
    }
    ASSERT_EQ(range_bytes.size(), 2u);
    EXPECT_EQ(range_bytes[0], range_bytes[1]) << "kOn against a server without codecs sends the bytes of kOff (no acceptCodecs)";
    EXPECT_EQ(server.compressed(), (std::vector<bool>{false, false, false}));
}

}  // namespace
