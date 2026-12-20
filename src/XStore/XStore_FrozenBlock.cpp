#include "include/XStore/XStore_FrozenBlock.h"

#include "include/XStore/XStore_Crc32c.h"
#include "include/XStore/XStore_FrozenColumns.h"
#include "include/XStore/XStore_Tunables.h"

#include <zstd.h>
#include <zstd_errors.h>

#if defined(__SSE2__)
#include <emmintrin.h>
#endif

#include <atomic>
#include <cstring>
#include <memory>
#include <new>

namespace xstore::frozen {
namespace {

struct CCtxFree { void operator()(ZSTD_CCtx *ctx) const { ZSTD_freeCCtx(ctx); } };
struct DCtxFree { void operator()(ZSTD_DCtx *ctx) const { ZSTD_freeDCtx(ctx); } };

uint32_t ImageCrc(BlockHeader header, const char *payload, size_t payload_size) {
    header.crc = 0;
    uint32_t crc = Crc32cInit();
    crc = Crc32cUpdate(crc, &header, sizeof header);
    crc = Crc32cUpdate(crc, payload, payload_size);
    return Crc32cFinal(crc);
}

#if defined(__SSE2__)
// One round of the 16x16 byte transpose: registers k and k + 8 are interleaved into 2k and 2k + 1. Four rounds swap rows and columns.
inline void Interleave(const __m128i (&in)[16], __m128i (&out)[16]) {
    for (size_t k = 0; k < 8; ++k) {
        out[2 * k] = _mm_unpacklo_epi8(in[k], in[k + 8]);
        out[2 * k + 1] = _mm_unpackhi_epi8(in[k], in[k + 8]);
    }
}

// 16 rows of 16 byte planes (each plane `stride` after the one before) become 16 pieces of 16 bytes, `length` apart.
inline void TransposeTile(const char *planes, size_t stride, char *out, size_t length) {
    __m128i a[16], b[16];
    for (size_t k = 0; k < 16; ++k) a[k] = _mm_loadu_si128(reinterpret_cast<const __m128i *>(planes + k * stride));
    Interleave(a, b);
    Interleave(b, a);
    Interleave(a, b);
    Interleave(b, a);
    for (size_t r = 0; r < 16; ++r) _mm_storeu_si128(reinterpret_cast<__m128i *>(out + r * length), a[r]);
}
#endif

std::atomic<bool> &DecoderAllocationFails() {
    static std::atomic<bool> fails{false};
    return fails;
}

DecodeStatus DecodePayload(const BlockHeader &header, const char *payload, char *raw_out, const CellBytes *want, uint32_t row_limit) {
    switch (static_cast<Method>(header.codec)) {
        case Method::kZstdRows: return detail::Unzstd(payload, header.compressed_length, raw_out, header.raw_length);
        case Method::kShuffle: {
            if (header.row_count == 0 || header.raw_length % header.row_count != 0) return DecodeStatus::kCorrupt;
            thread_local std::string planes;
            planes.resize(header.raw_length);
            const DecodeStatus status = detail::Unzstd(payload, header.compressed_length, planes.data(), planes.size());
            if (status != DecodeStatus::kOk) return status;
            detail::UnshuffleBytes(planes.data(), header.row_count, header.raw_length / header.row_count, raw_out);
            return DecodeStatus::kOk;
        }
        case Method::kColumns: {
            if (header.row_count == 0 || header.raw_length % header.row_count != 0) return DecodeStatus::kCorrupt;
            const uint32_t row_length = header.raw_length / header.row_count;
            return DecodeColumns(payload, header.compressed_length, header.row_count, row_length, raw_out, want, (header.flags & FLAG_ZSTD_COLUMNS) != 0, row_limit);
        }
    }
    return DecodeStatus::kCorrupt;
}

}  // namespace

const char *MethodName(Method method) {
    switch (method) {
        case Method::kZstdRows: return "zstd";
        case Method::kShuffle: return "shuffle";
        case Method::kColumns: return "columns";
    }
    return "unknown";
}

namespace detail {

bool AppendZstd(const char *src, size_t size, int level, std::string &out) {
    thread_local std::unique_ptr<ZSTD_CCtx, CCtxFree> ctx;
    if (!ctx) ctx.reset(ZSTD_createCCtx());   // a failed allocation is retried by the next call, never remembered
    if (!ctx) return false;
    const size_t at = out.size();
    out.resize(at + ZSTD_compressBound(size));
    const size_t got = ZSTD_compressCCtx(ctx.get(), out.data() + at, out.size() - at, src, size, level);
    if (ZSTD_isError(got)) return false;
    out.resize(at + got);
    return true;
}

DecodeStatus Unzstd(const char *src, size_t size, char *out, size_t raw_size) {
    thread_local std::unique_ptr<ZSTD_DCtx, DCtxFree> ctx;
    if (!ctx) ctx.reset(ZSTD_createDCtx());   // as in AppendZstd: retried, never remembered
    if (!ctx) return DecodeStatus::kNoMemory;
    const size_t got = ZSTD_decompressDCtx(ctx.get(), out, raw_size, src, size);
    if (ZSTD_isError(got)) return ZSTD_getErrorCode(got) == ZSTD_error_memory_allocation ? DecodeStatus::kNoMemory : DecodeStatus::kCorrupt;
    return got == raw_size ? DecodeStatus::kOk : DecodeStatus::kCorrupt;
}

void ShuffleBytes(const char *source, size_t rows, size_t length, char *planes) {
    for (size_t b = 0; b < length; ++b) {
        for (size_t r = 0; r < rows; ++r) planes[b * rows + r] = source[r * length + b];
    }
}

void UnshuffleBytes(const char *planes, size_t rows, size_t length, char *out) {
    size_t wide = 0, deep = 0;   // the bytes and rows covered by whole tiles
#if defined(__SSE2__)
    wide = length & ~size_t{15};
    deep = rows & ~size_t{15};
    for (size_t b = 0; b < wide; b += 16) {
        for (size_t r = 0; r < deep; r += 16) TransposeTile(planes + b * rows + r, rows, out + r * length + b, length);
    }
#endif
    for (size_t b = 0; b < length; ++b) {
        for (size_t r = b < wide ? deep : 0; r < rows; ++r) out[r * length + b] = planes[b * rows + r];
    }
}

}  // namespace detail

bool EncodeBlock(Method method, const char *rows, uint32_t raw_length, uint32_t row_count, uint64_t sequence, const ColumnLayout *columns,
                 std::string &image, ColumnHints *hints) {
    if (raw_length == 0) return false;
    image.assign(BLOCK_HEADER_BYTES, '\0');
    uint8_t flags = 0;
    switch (method) {
        case Method::kZstdRows:
            if (!detail::AppendZstd(rows, raw_length, XStoreTunables::FREEZE_ZSTD_LEVEL, image)) return false;
            break;
        case Method::kShuffle: {
            if (row_count == 0 || raw_length % row_count != 0) return false;
            thread_local std::string planes;
            planes.resize(raw_length);
            detail::ShuffleBytes(rows, row_count, raw_length / row_count, planes.data());
            if (!detail::AppendZstd(planes.data(), planes.size(), XStoreTunables::FREEZE_SHUFFLE_ZSTD_LEVEL, image)) return false;
            break;
        }
        case Method::kColumns: {
            thread_local std::string payload;
            payload.clear();
            if (columns == nullptr || row_count == 0 || raw_length % row_count != 0 ||
                !EncodeColumns(rows, row_count, raw_length / row_count, *columns, payload, hints)) {
                return false;
            }
            thread_local std::string grouped;
            if (GroupColumns(payload, raw_length / row_count, grouped) &&
                grouped.size() * 100 <= payload.size() * (100 - XStoreTunables::FREEZE_COLUMNS_ZSTD_MIN_SAVING_PERCENT)) {
                image += grouped;
                flags = FLAG_ZSTD_COLUMNS;
            } else {
                image += payload;
            }
            break;
        }
    }
    const size_t payload = image.size() - BLOCK_HEADER_BYTES;
    if (payload > UINT32_MAX) return false;
    BlockHeader header{};
    header.magic = BLOCK_MAGIC;
    header.codec = static_cast<uint8_t>(method);
    header.version = BlockVersionOf(header.codec);
    header.flags = flags;
    header.sequence = sequence;
    header.row_count = row_count;
    header.raw_length = raw_length;
    header.compressed_length = static_cast<uint32_t>(payload);
    header.crc = ImageCrc(header, image.data() + BLOCK_HEADER_BYTES, payload);
    std::memcpy(image.data(), &header, sizeof header);
    return true;
}

bool ImageSavesEnough(size_t image_bytes, uint32_t raw_length, double min_ratio) {
    // The first test does not depend on min_ratio: below 1 or NaN, the second lets an image reach past the block's range.
    return image_bytes < raw_length && !(static_cast<double>(image_bytes) * min_ratio > static_cast<double>(raw_length));
}

void SetDecoderAllocationFailsForTests(bool fails) { DecoderAllocationFails().store(fails, std::memory_order_relaxed); }

DecodeStatus DecodeBlock(const char *image, size_t image_size, uint32_t expected_raw_length, uint32_t expected_row_count, char *raw_out,
                         uint64_t *sequence_out, const CellBytes *want, uint32_t row_limit) {
    if (image_size == 0 || static_cast<uint8_t>(image[0]) != BLOCK_MAGIC) return DecodeStatus::kNotFrozen;
    if (image_size < BLOCK_HEADER_BYTES) return DecodeStatus::kCorrupt;
    BlockHeader header;
    std::memcpy(&header, image, sizeof header);
    if (header.version != BlockVersionOf(header.codec) || !KnownFlags(header.codec, header.flags) || header.raw_length != expected_raw_length || header.row_count != expected_row_count ||
        header.compressed_length > image_size - BLOCK_HEADER_BYTES) {
        return DecodeStatus::kCorrupt;
    }
    const char *payload = image + BLOCK_HEADER_BYTES;
    if (ImageCrc(header, payload, header.compressed_length) != header.crc) return DecodeStatus::kCorrupt;
    if (DecoderAllocationFails().load(std::memory_order_relaxed)) return DecodeStatus::kNoMemory;
    try {
        const DecodeStatus status = DecodePayload(header, payload, raw_out, want, row_limit);
        if (status == DecodeStatus::kOk && sequence_out != nullptr) *sequence_out = header.sequence;
        return status;
    } catch (const std::bad_alloc &) {
        return DecodeStatus::kNoMemory;
    }
}

}  // namespace xstore::frozen
