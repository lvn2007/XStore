// The wire frame codec (include/Networking/XStore_WireFrame.h): round trips, refusal of every malformed frame, and a fuzz loop
// (run it under ASan/UBSan on Mystic: the decoder is a server-side attack surface).
#include <gtest/gtest.h>

#include <sys/mman.h>

#include <cstdint>
#include <cstdlib>
#include <random>
#include <string>
#include <vector>

#include "include/Networking/XStore_WireFrame.h"
#include "include/Networking/ZMQ_WireConfig.h"

namespace {
using namespace xstore_wire;

std::string Compressible(size_t n) {
    std::string s(n, '\0');
    for (size_t i = 0; i < n; ++i) s[i] = static_cast<char>('a' + (i / 7) % 5);
    return s;
}

std::string RandomBytes(size_t n, uint32_t seed) {
    std::mt19937 gen(seed);
    std::string s(n, '\0');
    for (char &c : s) c = static_cast<char>(gen());
    return s;
}

std::string FrameOf(const std::string &raw, int level = DEFAULT_LEVEL) {
    std::string frame(FrameBound(raw.size()), '\0');
    const size_t n = Compress(raw.data(), raw.size(), level, frame.data(), frame.size());
    frame.resize(n);
    return frame;
}

// Header + payload of a hand-made frame, for the malformed cases.
std::string Handmade(uint8_t codec, uint32_t raw_len, const std::string &payload) {
    std::string frame;
    frame.push_back('\0');
    frame.push_back(static_cast<char>(codec));
    for (int shift = 0; shift < 32; shift += 8) frame.push_back(static_cast<char>((raw_len >> shift) & 0xFF));
    return frame + payload;
}

Status Decode(const std::string &frame, uint32_t mask, size_t max_raw, std::string *out = nullptr) {
    Header header;
    Status status = ParseHeader(frame.data(), frame.size(), mask, max_raw, header);
    if (status != Status::kOk) return status;
    std::string raw(header.raw_len, '\0');
    status = Decompress(frame.data(), frame.size(), header, raw.data());
    if (status == Status::kOk && out != nullptr) *out = std::move(raw);
    return status;
}

TEST(WireFrameTest, CompressibleMessagesRoundTripAtEveryLevel) {
    for (const size_t size : {size_t{1}, size_t{100}, size_t{65536}, size_t{1} << 20}) {
        for (const int level : {-5, 1, 3}) {
            const std::string raw = Compressible(size);
            const std::string frame = FrameOf(raw, level);
            if (size < 100) continue;   // tiny inputs may not shrink; the next test covers the "send raw" answer
            ASSERT_FALSE(frame.empty()) << size << " level " << level;
            EXPECT_EQ(static_cast<uint8_t>(frame[0]), FRAME_MARK);
            EXPECT_EQ(static_cast<uint8_t>(frame[1]), CODEC_ZSTD);
            EXPECT_LT(frame.size() * 10, raw.size() * 9);
            std::string back;
            ASSERT_EQ(Decode(frame, CODEC_MASK_ZSTD, MAX_RAW_BYTES, &back), Status::kOk);
            EXPECT_EQ(back, raw);
        }
    }
}

TEST(WireFrameTest, DataThatDoesNotShrinkIsNotFramed) {
    const std::string raw = RandomBytes(size_t{1} << 20, 7);
    EXPECT_TRUE(FrameOf(raw).empty()) << "a frame more than 90 % of the raw size is sent raw";
    std::string frame(FrameBound(raw.size()), '\0');
    bool incompressible = false;
    EXPECT_EQ(Compress(raw.data(), raw.size(), DEFAULT_LEVEL, frame.data(), frame.size(), &incompressible), 0u);
    EXPECT_TRUE(incompressible);
    const std::string good = Compressible(1 << 16);
    frame.assign(FrameBound(good.size()), '\0');
    EXPECT_GT(Compress(good.data(), good.size(), DEFAULT_LEVEL, frame.data(), frame.size(), &incompressible), 0u);
    EXPECT_FALSE(incompressible);
}

TEST(WireFrameTest, EmptyInputIsNotFramed) {
    EXPECT_TRUE(FrameOf("").empty());
}

TEST(WireFrameTest, ABufferTooSmallForTheFrameIsNotFramed) {
    const std::string raw = Compressible(1 << 16);
    std::string small(64, '\0');
    bool incompressible = true;
    EXPECT_EQ(Compress(raw.data(), raw.size(), DEFAULT_LEVEL, small.data(), small.size(), &incompressible), 0u);
    EXPECT_FALSE(incompressible) << "a failure, not the 90 % rule";
}

// A frame over MAX_RAW_BYTES would be refused by every receiver, so it is never made: the message goes raw. src and dst are real, untouched
// anonymous mappings (MAP_NORESERVE: no memory is committed) with dst as big as FrameBound asks, so only the size guard can refuse; without it
// zstd reads the zero pages and returns a frame.
TEST(WireFrameTest, AMessageOverMaxRawBytesIsNotFramed) {
    struct Mapping {
        size_t size;
        void *data = mmap(nullptr, size, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
        ~Mapping() {
            if (data != MAP_FAILED) munmap(data, size);
        }
    };
    const size_t raw_size = MAX_RAW_BYTES + 1;
    const Mapping src{raw_size};
    const Mapping dst{FrameBound(raw_size)};
    if (src.data == MAP_FAILED || dst.data == MAP_FAILED) GTEST_SKIP() << "no address space for two 1 GiB mappings";
    bool incompressible = true;
    EXPECT_EQ(Compress(src.data, raw_size, DEFAULT_LEVEL, static_cast<char *>(dst.data), dst.size, &incompressible), 0u);
    EXPECT_FALSE(incompressible) << "refused for its size, not by the 90 % rule";
}

TEST(WireFrameTest, ABytesStreamThatIsNotAFrameIsReportedAsSuch) {
    const std::string protobuf_like = "\x42\x05hello";   // tag of field 8 (BatchInsert), as a real request starts
    Header header;
    EXPECT_EQ(ParseHeader(protobuf_like.data(), protobuf_like.size(), CODEC_MASK_ZSTD, MAX_RAW_BYTES, header), Status::kNotCompressed);
    EXPECT_EQ(ParseHeader("", 0, CODEC_MASK_ZSTD, MAX_RAW_BYTES, header), Status::kNotCompressed);
}

TEST(WireFrameTest, MalformedFramesAreRefused) {
    const std::string raw = Compressible(1 << 16);
    const std::string good = FrameOf(raw);
    ASSERT_FALSE(good.empty());
    const std::string payload = good.substr(FRAME_HEADER_BYTES);

    EXPECT_EQ(Decode(good.substr(0, FRAME_HEADER_BYTES - 1), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kBadFrame) << "truncated header";
    EXPECT_EQ(Decode(Handmade(0, 1 << 16, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kUnknownCodec) << "codec 0";
    EXPECT_EQ(Decode(Handmade(2, 1 << 16, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kUnknownCodec) << "lz4 is reserved, not accepted";
    EXPECT_EQ(Decode(Handmade(3, 1 << 16, payload), 0x7, MAX_RAW_BYTES), Status::kUnknownCodec) << "a codec in the mask but not implemented";
    EXPECT_EQ(Decode(good, 0, MAX_RAW_BYTES), Status::kUnknownCodec) << "a peer that accepts no codec";
    EXPECT_EQ(Decode(Handmade(CODEC_ZSTD, 0xFFFFFFFFu, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kTooLarge);
    EXPECT_EQ(Decode(good, CODEC_MASK_ZSTD, raw.size() - 1), Status::kTooLarge) << "raw_len over the caller's limit";
    EXPECT_EQ(Decode(Handmade(CODEC_ZSTD, (1 << 16) + 1, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kCorrupt) << "raw_len bigger than the real size";
    EXPECT_EQ(Decode(Handmade(CODEC_ZSTD, (1 << 16) - 1, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kCorrupt) << "raw_len smaller than the real size";
    EXPECT_EQ(Decode(good.substr(0, good.size() - 5), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kCorrupt) << "truncated payload";
    EXPECT_EQ(Decode(good + "x", CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kCorrupt) << "bytes after the zstd frame";
    EXPECT_EQ(Decode(Handmade(CODEC_ZSTD, 10, ""), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kCorrupt) << "no payload";
}

// Whatever the bytes, the decoder answers with a status and stays inside its buffer (the value of this test is under ASan/UBSan).
TEST(WireFrameTest, MutatedFramesNeverCrashTheDecoder) {
    const std::string seed_frame = FrameOf(Compressible(1 << 15));
    ASSERT_FALSE(seed_frame.empty());
    std::mt19937 gen(12345);
    for (int round = 0; round < 20000; ++round) {
        std::string frame = seed_frame;
        switch (gen() % 4) {
            case 0: frame[gen() % frame.size()] = static_cast<char>(gen()); break;
            case 1: frame.resize(gen() % (frame.size() + 1)); break;
            case 2: frame += RandomBytes(gen() % 64, gen()); break;
            default: for (int k = 0; k < 4; ++k) frame[gen() % std::min<size_t>(frame.size(), 64)] = static_cast<char>(gen()); break;
        }
        std::string out;
        const Status status = Decode(frame, CODEC_MASK_ZSTD, size_t{1} << 20, &out);
        if (status == Status::kOk) {
            EXPECT_FALSE(frame.empty());
        }
    }
}

// The size guard of Decompress itself: ParseHeader already refuses such a frame, but a caller that skipped it must not make size - 6 wrap.
TEST(WireFrameTest, DecompressRefusesAFrameShorterThanItsHeader) {
    const Header header{CODEC_ZSTD, 0};
    char dst[1] = {};
    const char bytes[FRAME_HEADER_BYTES] = {};
    for (size_t size = 0; size < FRAME_HEADER_BYTES; ++size)
        EXPECT_EQ(Decompress(bytes, size, header, dst), Status::kBadFrame) << size << " bytes";
}

Status ContentSizeOf(const std::string &frame) {
    Header header;
    const Status status = ParseHeader(frame.data(), frame.size(), CODEC_MASK_ZSTD, MAX_RAW_BYTES, header);
    return status == Status::kOk ? CheckContentSize(frame.data(), frame.size(), header) : status;
}

// The pre-allocation check: a raw_len the zstd frame contradicts is refused without allocating raw_len bytes.
TEST(WireFrameTest, CheckContentSizeRefusesARawLenTheZstdFrameContradicts) {
    const std::string raw = Compressible(1 << 16);
    const std::string good = FrameOf(raw);
    ASSERT_FALSE(good.empty());
    const std::string payload = good.substr(FRAME_HEADER_BYTES);
    const auto max_len = static_cast<uint32_t>(MAX_RAW_BYTES);

    EXPECT_EQ(ContentSizeOf(good), Status::kOk);
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, (1 << 16) + 7, payload)), Status::kCorrupt) << "raw_len bigger than declared";
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, (1 << 16) - 7, payload)), Status::kCorrupt) << "raw_len smaller than declared";
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, max_len, "")), Status::kCorrupt) << "1 GiB claimed, no payload";
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, max_len, RandomBytes(64, 3))), Status::kCorrupt) << "1 GiB claimed, garbage payload";
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, max_len, payload)), Status::kCorrupt) << "1 GiB claimed, real 64 KiB payload";
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, 1 << 16, payload.substr(0, 3))), Status::kCorrupt) << "zstd header cut short";

    Header header{CODEC_ZSTD, 0};
    EXPECT_EQ(CheckContentSize(good.data(), FRAME_HEADER_BYTES - 1, header), Status::kBadFrame);
    header.codec = 2;
    EXPECT_EQ(CheckContentSize(good.data(), good.size(), header), Status::kUnknownCodec);
}

// A zstd frame that does not declare its content size (as a streaming compressor writes it) passes the check; Decompress still checks the size.
TEST(WireFrameTest, CheckContentSizeLetsAnUndeclaredSizeThroughToDecompress) {
    const std::string raw = Compressible(1 << 16);
    std::unique_ptr<ZSTD_CCtx, detail::CCtxFree> cctx(ZSTD_createCCtx());
    ASSERT_EQ(ZSTD_isError(ZSTD_CCtx_setParameter(cctx.get(), ZSTD_c_contentSizeFlag, 0)), 0u);
    std::string payload(ZSTD_compressBound(raw.size()), '\0');
    const size_t n = ZSTD_compress2(cctx.get(), payload.data(), payload.size(), raw.data(), raw.size());
    ASSERT_EQ(ZSTD_isError(n), 0u);
    payload.resize(n);
    ASSERT_EQ(ZSTD_getFrameContentSize(payload.data(), payload.size()), ZSTD_CONTENTSIZE_UNKNOWN);

    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, 1 << 16, payload)), Status::kOk);
    std::string back;
    EXPECT_EQ(Decode(Handmade(CODEC_ZSTD, 1 << 16, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES, &back), Status::kOk);
    EXPECT_EQ(back, raw);
    EXPECT_EQ(ContentSizeOf(Handmade(CODEC_ZSTD, (1 << 16) + 7, payload)), Status::kOk) << "undeclared: only Decompress can tell";
    EXPECT_EQ(Decode(Handmade(CODEC_ZSTD, (1 << 16) + 7, payload), CODEC_MASK_ZSTD, MAX_RAW_BYTES), Status::kCorrupt);
}

// XSTORE_WIRE_* parsing (ZMQ_WireConfig.h): a value out of range keeps the default instead of being truncated or taken as is.
class WireConfigEnvTest : public ::testing::Test {
protected:
    void TearDown() override {
        unsetenv("XSTORE_WIRE_CODECS");
        unsetenv("XSTORE_WIRE_COMPRESS_MAX_BUSY");
        xstore::wire::ResetForTests();
    }
    static xstore::wire::Config With(const char *name, const char *value) {
        setenv(name, value, 1);
        xstore::wire::ResetForTests();
        return xstore::wire::Get();
    }
};

TEST_F(WireConfigEnvTest, CodecsMaskIsRangeCheckedBeforeNarrowing) {
    const uint32_t def = xstore::wire::Config{}.codecs;
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "0").codecs, 0u);
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "1").codecs, CODEC_MASK_ZSTD);
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "2").codecs, 0u) << "lz4 is reserved, not implemented";
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "4294967296").codecs, def) << "2^32 must not narrow to 0";
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "4294967297").codecs, def) << "2^32 + 1 must not narrow to 1";
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "18446744073709551617").codecs, def) << "ERANGE";
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "-1").codecs, def);
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", " -2").codecs, def);
    EXPECT_EQ(With("XSTORE_WIRE_CODECS", "1x").codecs, def);
}

TEST_F(WireConfigEnvTest, MaxBusyAcceptsOnlyZeroToOne) {
    const double def = xstore::wire::Config{}.max_busy;
    EXPECT_EQ(With("XSTORE_WIRE_COMPRESS_MAX_BUSY", "0.5").max_busy, 0.5);
    EXPECT_EQ(With("XSTORE_WIRE_COMPRESS_MAX_BUSY", "0").max_busy, 0.0);
    EXPECT_EQ(With("XSTORE_WIRE_COMPRESS_MAX_BUSY", "1").max_busy, 1.0);
    for (const char *bad : {"nan", "inf", "-inf", "-0.1", "1.5"})
        EXPECT_EQ(With("XSTORE_WIRE_COMPRESS_MAX_BUSY", bad).max_busy, def) << bad;
}

TEST(WireFrameTest, ScratchBufferGrowsReusesAndShrinks) {
    ScratchBuffer scratch;
    char *first = scratch.Reserve(1000);
    ASSERT_NE(first, nullptr);
    EXPECT_EQ(scratch.Reserve(500), first) << "a smaller request reuses the buffer";
    (void)scratch.Reserve(size_t{1} << 20);
    scratch.ShrinkIfLarge(1 << 10);
    EXPECT_EQ(scratch.Capacity(), 0u) << "a buffer over the keep limit is freed";
    (void)scratch.Reserve(100);
    scratch.ShrinkIfLarge(1 << 10);
    EXPECT_GE(scratch.Capacity(), 100u) << "a small buffer is kept";
}

}  // namespace
