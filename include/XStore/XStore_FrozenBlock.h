#pragma once
// The image of a frozen block (docs/superpowers/specs/2026-11-22-cold-block-compression-design.md, "On-disk format"): the byte range of a freeze
// block holds [64-byte header][zstd payload] at its start and a hole after it. The first byte is 0xFB: a raw slot starts with 0x00 or 0x01, so a
// reader that does not know about frozen blocks fails the LiveAndSane check instead of misreading a row. That is guaranteed for the block's first slot
// only: later slots that fall on payload bytes are rejected only with high probability.
#include <cstddef>
#include <cstdint>
#include <string>
#include <type_traits>

namespace xstore::frozen {

inline constexpr uint8_t BLOCK_MAGIC = 0xFB;
inline constexpr uint8_t BLOCK_VERSION = 1;
inline constexpr uint8_t CODEC_ZSTD = 1;
inline constexpr size_t BLOCK_HEADER_BYTES = 64;

// Little-endian host assumed, as for every other raw-struct file of XStore (.zmap, .catidx).
struct BlockHeader {
    uint8_t magic;
    uint8_t version;
    uint8_t codec;
    uint8_t flags;
    uint32_t crc;       // CRC32C of this header with crc = 0, then the payload
    uint64_t sequence;  // grows by one at every rewrite of the block (journal redo ordering, diagnostics)
    uint32_t row_count;
    uint32_t raw_length;
    uint32_t compressed_length;
    uint8_t reserved[36];
};
static_assert(sizeof(BlockHeader) == BLOCK_HEADER_BYTES);
static_assert(std::is_trivially_copyable_v<BlockHeader>);

// Compresses `rows` (raw_length bytes, row_count rows) into `image` = header + payload. False when the image would not be smaller than raw_length or
// would be bigger than raw_length / min_ratio (the block stays raw), or zstd fails (a context allocation included); `image` then holds nothing usable.
[[nodiscard]] bool EncodeBlock(const char *rows, uint32_t raw_length, uint32_t row_count, uint64_t sequence, int level, double min_ratio,
                               std::string &image);

enum class DecodeStatus { kOk, kNotFrozen, kCorrupt, kNoMemory };

// kNotFrozen: the bytes do not start with the magic (a raw slot or a hole). kCorrupt: anything else wrong with the image (version, codec, flags,
// lengths, CRC, zstd). kNoMemory: the decompression context (or zstd's workspace) could not be allocated: the image may be intact, and a later call
// tries again; readers must report it as a failure, never as absent rows.
// On kOk raw_out holds expected_raw_length bytes; the block's sequence is stored in *sequence_out when given.
[[nodiscard]] DecodeStatus DecodeBlock(const char *image, size_t image_size, uint32_t expected_raw_length, char *raw_out, uint64_t *sequence_out = nullptr);

// Tests: every DecodeBlock returns kNoMemory while set.
void SetDecoderAllocationFailsForTests(bool fails);

// Whether a block range starts with an image (its first byte).
[[nodiscard]] inline bool LooksFrozen(const char *range_start) { return static_cast<uint8_t>(range_start[0]) == BLOCK_MAGIC; }

}  // namespace xstore::frozen
