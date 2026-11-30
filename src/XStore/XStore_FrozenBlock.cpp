#include "include/XStore/XStore_FrozenBlock.h"

#include "include/XStore/XStore_Crc32c.h"

#include <zstd.h>
#include <zstd_errors.h>

#include <atomic>
#include <cstring>
#include <memory>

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

std::atomic<bool> &DecoderAllocationFails() {
    static std::atomic<bool> fails{false};
    return fails;
}

}  // namespace

bool EncodeBlock(const char *rows, uint32_t raw_length, uint32_t row_count, uint64_t sequence, int level, double min_ratio, std::string &image) {
    if (raw_length == 0) return false;
    thread_local std::unique_ptr<ZSTD_CCtx, CCtxFree> ctx;
    if (!ctx) ctx.reset(ZSTD_createCCtx());   // a failed allocation is retried by the next call, never remembered
    if (!ctx) return false;
    const size_t bound = ZSTD_compressBound(raw_length);
    image.resize(BLOCK_HEADER_BYTES + bound);
    const size_t payload = ZSTD_compressCCtx(ctx.get(), image.data() + BLOCK_HEADER_BYTES, bound, rows, raw_length, level);
    if (ZSTD_isError(payload)) return false;
    const size_t image_bytes = BLOCK_HEADER_BYTES + payload;
    // The first test does not depend on min_ratio: below 1 or NaN, the second lets an image reach past the block's range.
    if (image_bytes >= raw_length || static_cast<double>(image_bytes) * min_ratio > static_cast<double>(raw_length)) return false;
    image.resize(image_bytes);
    BlockHeader header{};
    header.magic = BLOCK_MAGIC;
    header.version = BLOCK_VERSION;
    header.codec = CODEC_ZSTD;
    header.sequence = sequence;
    header.row_count = row_count;
    header.raw_length = raw_length;
    header.compressed_length = static_cast<uint32_t>(payload);
    header.crc = ImageCrc(header, image.data() + BLOCK_HEADER_BYTES, payload);
    std::memcpy(image.data(), &header, sizeof header);
    return true;
}

void SetDecoderAllocationFailsForTests(bool fails) { DecoderAllocationFails().store(fails, std::memory_order_relaxed); }

DecodeStatus DecodeBlock(const char *image, size_t image_size, uint32_t expected_raw_length, char *raw_out, uint64_t *sequence_out) {
    if (image_size == 0 || static_cast<uint8_t>(image[0]) != BLOCK_MAGIC) return DecodeStatus::kNotFrozen;
    if (image_size < BLOCK_HEADER_BYTES) return DecodeStatus::kCorrupt;
    BlockHeader header;
    std::memcpy(&header, image, sizeof header);
    if (header.version != BLOCK_VERSION || header.codec != CODEC_ZSTD || header.flags != 0 || header.raw_length != expected_raw_length ||
        header.compressed_length > image_size - BLOCK_HEADER_BYTES) {
        return DecodeStatus::kCorrupt;
    }
    const char *payload = image + BLOCK_HEADER_BYTES;
    if (ImageCrc(header, payload, header.compressed_length) != header.crc) return DecodeStatus::kCorrupt;
    thread_local std::unique_ptr<ZSTD_DCtx, DCtxFree> ctx;
    if (DecoderAllocationFails().load(std::memory_order_relaxed)) return DecodeStatus::kNoMemory;
    if (!ctx) ctx.reset(ZSTD_createDCtx());   // as in EncodeBlock: retried, never remembered
    if (!ctx) return DecodeStatus::kNoMemory;
    const size_t got = ZSTD_decompressDCtx(ctx.get(), raw_out, header.raw_length, payload, header.compressed_length);
    if (ZSTD_isError(got)) return ZSTD_getErrorCode(got) == ZSTD_error_memory_allocation ? DecodeStatus::kNoMemory : DecodeStatus::kCorrupt;
    if (got != header.raw_length) return DecodeStatus::kCorrupt;
    if (sequence_out != nullptr) *sequence_out = header.sequence;
    return DecodeStatus::kOk;
}

}  // namespace xstore::frozen
