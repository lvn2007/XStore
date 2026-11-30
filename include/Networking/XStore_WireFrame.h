#pragma once
// The wire compression frame (docs/superpowers/specs/2026-11-22-wire-compression-design.md):
//   [0x00][codec u8][raw_len u32 little-endian][payload]
// A serialized protobuf message never starts with 0x00 (field number 0 is invalid), so a raw message and a framed one cannot be confused.
// Shared by the server and the header-only client (client_src/Cpp/XStore_WireFrame.h is a symlink to this file): no protobuf, no ZMQ here.
#include <zstd.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>

namespace xstore_wire {

inline constexpr uint8_t FRAME_MARK = 0x00;
inline constexpr size_t FRAME_HEADER_BYTES = 6;
inline constexpr uint8_t CODEC_ZSTD = 1;                         // 2 = lz4 and 3 = DEFLATE are reserved
inline constexpr uint32_t CODEC_MASK_ZSTD = 1u << (CODEC_ZSTD - 1);
inline constexpr int DEFAULT_LEVEL = 1;
inline constexpr size_t MIN_COMPRESS_BYTES = 64 * 1024;          // a smaller message is never worth the frame
inline constexpr size_t MAX_RAW_BYTES = size_t{1} << 30;         // raw_len above this is refused before anything is allocated

// The bit of a codec id in a capability mask; 0 for an id outside 1..32.
[[nodiscard]] constexpr uint32_t MaskOf(uint8_t codec_id) { return codec_id >= 1 && codec_id <= 32 ? uint32_t{1} << (codec_id - 1) : 0; }

enum class Status { kOk, kNotCompressed, kBadFrame, kUnknownCodec, kTooLarge, kCorrupt };

struct Header {
    uint8_t codec = 0;
    uint32_t raw_len = 0;
};

// kNotCompressed: the bytes do not start with the frame mark (an ordinary protobuf message, or empty). kUnknownCodec: the codec id is not in
// accepted_mask. kTooLarge: raw_len is over max_raw (checked before the caller allocates anything).
[[nodiscard]] inline Status ParseHeader(const void *data, size_t size, uint32_t accepted_mask, size_t max_raw, Header &out) noexcept {
    const auto *p = static_cast<const uint8_t *>(data);
    if (size == 0 || p[0] != FRAME_MARK) return Status::kNotCompressed;
    if (size < FRAME_HEADER_BYTES) return Status::kBadFrame;
    if ((accepted_mask & MaskOf(p[1])) == 0) return Status::kUnknownCodec;
    const uint32_t raw_len = static_cast<uint32_t>(p[2]) | (static_cast<uint32_t>(p[3]) << 8) | (static_cast<uint32_t>(p[4]) << 16) |
                             (static_cast<uint32_t>(p[5]) << 24);
    if (raw_len > max_raw) return Status::kTooLarge;
    out.codec = p[1];
    out.raw_len = raw_len;
    return Status::kOk;
}

namespace detail {
struct CCtxFree { void operator()(ZSTD_CCtx *ctx) const { ZSTD_freeCCtx(ctx); } };
struct DCtxFree { void operator()(ZSTD_DCtx *ctx) const { ZSTD_freeDCtx(ctx); } };
}  // namespace detail

// Decodes the payload of a frame whose header ParseHeader accepted into dst (header.raw_len bytes). The decoded size must equal raw_len exactly.
[[nodiscard]] inline Status Decompress(const void *data, size_t size, const Header &header, void *dst) noexcept {
    if (size < FRAME_HEADER_BYTES) return Status::kBadFrame;  // size - FRAME_HEADER_BYTES below must not wrap
    if (header.codec != CODEC_ZSTD) return Status::kUnknownCodec;
    thread_local std::unique_ptr<ZSTD_DCtx, detail::DCtxFree> ctx(ZSTD_createDCtx());
    if (!ctx) return Status::kCorrupt;
    const size_t got = ZSTD_decompressDCtx(ctx.get(), dst, header.raw_len, static_cast<const char *>(data) + FRAME_HEADER_BYTES,
                                           size - FRAME_HEADER_BYTES);
    return (!ZSTD_isError(got) && got == header.raw_len) ? Status::kOk : Status::kCorrupt;
}

// A look at the zstd frame header only (no allocation, no decoding), for a frame ParseHeader accepted: when the payload declares its content size
// it must equal raw_len, so a frame that lies about raw_len is refused before the caller allocates raw_len bytes. A payload that does not declare
// it (a streamed zstd frame) passes; Decompress still checks the exact size.
[[nodiscard]] inline Status CheckContentSize(const void *data, size_t size, const Header &header) noexcept {
    if (size < FRAME_HEADER_BYTES) return Status::kBadFrame;
    if (header.codec != CODEC_ZSTD) return Status::kUnknownCodec;
    const unsigned long long declared =
        ZSTD_getFrameContentSize(static_cast<const char *>(data) + FRAME_HEADER_BYTES, size - FRAME_HEADER_BYTES);
    if (declared == ZSTD_CONTENTSIZE_UNKNOWN) return Status::kOk;
    return declared == header.raw_len ? Status::kOk : Status::kCorrupt;   // ZSTD_CONTENTSIZE_ERROR (empty, bad magic, cut header) included
}

// The most bytes a frame of raw_size bytes can take.
[[nodiscard]] inline size_t FrameBound(size_t raw_size) { return FRAME_HEADER_BYTES + ZSTD_compressBound(raw_size); }

static_assert(MAX_RAW_BYTES <= UINT32_MAX, "raw_len is a 4-byte field");

// Writes the frame of src into dst (capacity >= FrameBound(raw_size)) and returns its size; 0 means "send the message raw": it is empty or over
// MAX_RAW_BYTES (a receiver would refuse the frame), the buffer is too small, zstd failed, or the frame would be more than 90 % of the raw size
// (only that case sets *incompressible). Nothing is read from src or written to dst before these checks.
[[nodiscard]] inline size_t Compress(const void *src, size_t raw_size, int level, char *dst, size_t dst_capacity, bool *incompressible = nullptr) {
    if (incompressible != nullptr) *incompressible = false;
    if (raw_size == 0 || raw_size > MAX_RAW_BYTES || dst_capacity < FrameBound(raw_size)) return 0;
    thread_local std::unique_ptr<ZSTD_CCtx, detail::CCtxFree> ctx(ZSTD_createCCtx());
    if (!ctx) return 0;
    const size_t payload = ZSTD_compressCCtx(ctx.get(), dst + FRAME_HEADER_BYTES, dst_capacity - FRAME_HEADER_BYTES, src, raw_size, level);
    if (ZSTD_isError(payload)) return 0;
    const size_t total = FRAME_HEADER_BYTES + payload;
    if (total * 10 > raw_size * 9) {
        if (incompressible != nullptr) *incompressible = true;
        return 0;
    }
    const auto len = static_cast<uint32_t>(raw_size);
    dst[0] = static_cast<char>(FRAME_MARK);
    dst[1] = static_cast<char>(CODEC_ZSTD);
    for (int k = 0; k < 4; ++k) dst[2 + k] = static_cast<char>((len >> (8 * k)) & 0xFF);
    return total;
}

// A reusable buffer for decoded requests: grows on demand, never zero-fills.
class ScratchBuffer {
public:
    [[nodiscard]] char *Reserve(size_t n) {
        if (n > capacity_) {
            buffer_.reset(new char[n]);
            capacity_ = n;
        }
        return buffer_.get();
    }
    // A worker must not keep a huge request's buffer for the rest of the process's life.
    void ShrinkIfLarge(size_t keep_bytes = size_t{64} << 20) {
        if (capacity_ > keep_bytes) {
            buffer_.reset();
            capacity_ = 0;
        }
    }
    [[nodiscard]] size_t Capacity() const { return capacity_; }

private:
    std::unique_ptr<char[]> buffer_;
    size_t capacity_ = 0;
};

}  // namespace xstore_wire
