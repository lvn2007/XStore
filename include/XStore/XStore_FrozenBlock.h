#pragma once
// The image of a frozen block (docs/superpowers/specs/2026-11-29-frozen-block-methods-design.md): the byte range of a freeze block holds
// [64-byte header][payload] at its start and a hole after it. The first byte is 0xFB: a raw slot starts with 0x00 or 0x01, so a reader that does
// not know about frozen blocks fails the LiveAndSane check instead of misreading a row. That is guaranteed for the block's first slot only: later
// slots that fall on payload bytes are rejected only with high probability.
#include <array>
#include <cstddef>
#include <cstdint>
#include <string>
#include <type_traits>

namespace xstore::frozen {

struct ColumnLayout;   // XStore_FrozenColumns.h
struct ColumnHints;    // XStore_FrozenColumns.h

inline constexpr uint8_t BLOCK_MAGIC = 0xFB;
inline constexpr uint8_t BLOCK_VERSION = 1;          // zstd and shuffle images
inline constexpr uint8_t COLUMNS_BLOCK_VERSION = 2;  // column images: varint stream headers, run lengths, min-delta and Huffman residuals (2026-12-20); a column image of version 1 reads as corrupt
inline constexpr size_t BLOCK_HEADER_BYTES = 64;

// How a block's rows are packed. The value is the header's codec byte.
enum class Method : uint8_t { kZstdRows = 1, kShuffle = 2, kColumns = 3 };
inline constexpr size_t METHOD_COUNT = 3;
inline constexpr std::array<Method, METHOD_COUNT> METHODS = {Method::kZstdRows, Method::kShuffle, Method::kColumns};
[[nodiscard]] constexpr uint8_t MethodBit(Method method) { return static_cast<uint8_t>(1u << (static_cast<unsigned>(method) - 1u)); }
inline constexpr uint8_t ALL_METHODS = MethodBit(Method::kZstdRows) | MethodBit(Method::kShuffle) | MethodBit(Method::kColumns);
[[nodiscard]] const char *MethodName(Method method);
// The version byte an image of this codec carries.
[[nodiscard]] constexpr uint8_t BlockVersionOf(uint8_t codec) { return codec == static_cast<uint8_t>(Method::kColumns) ? COLUMNS_BLOCK_VERSION : BLOCK_VERSION; }
// Whether a header's codec byte names a method (the check of anything that reads headers without decoding, as the rebuild of a freeze map does).
[[nodiscard]] constexpr bool KnownCodec(uint8_t codec) {
    return codec >= static_cast<uint8_t>(Method::kZstdRows) && codec <= static_cast<uint8_t>(Method::kColumns);
}

// Header flags. FLAG_ZSTD_COLUMNS (kColumns only): the column payload is grouped, zstd frames over groups of streams (GroupColumns), which saves the
// redundancy between neighboring streams and still lets a one-column read inflate one group.
// A block without it is read as before; an older build reads a block with it as corrupt, so the flag never shows up in a database an older build opens.
inline constexpr uint8_t FLAG_ZSTD_COLUMNS = 1;
[[nodiscard]] constexpr bool KnownFlags(uint8_t codec, uint8_t flags) {
    return (flags & ~FLAG_ZSTD_COLUMNS) == 0 && ((flags & FLAG_ZSTD_COLUMNS) == 0 || codec == static_cast<uint8_t>(Method::kColumns));
}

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

// Builds the image of `rows` (raw_length bytes, row_count rows of raw_length / row_count bytes) with `method`. columns: the database's cell layout,
// needed by kColumns only. False: the method cannot encode this block, or zstd failed; image then holds nothing usable. The image may be as large as
// the block or larger: ImageSavesEnough decides.
// hints (kColumns only): column encodings remembered between blocks, see XStore_FrozenColumns.h.
[[nodiscard]] bool EncodeBlock(Method method, const char *rows, uint32_t raw_length, uint32_t row_count, uint64_t sequence,
                               const ColumnLayout *columns, std::string &image, ColumnHints *hints = nullptr);

// An image may replace its block only when it is smaller than it and image_bytes * min_ratio <= raw_length.
[[nodiscard]] bool ImageSavesEnough(size_t image_bytes, uint32_t raw_length, double min_ratio);

enum class DecodeStatus { kOk, kNotFrozen, kCorrupt, kNoMemory };

// The bytes of a row slot a reader needs besides the row header.
struct CellBytes {
    uint32_t offset = 0;
    uint32_t width = 0;
};

// kNotFrozen: the bytes do not start with the magic (a raw slot or a hole). kCorrupt: anything else wrong with the image (version, codec, flags,
// lengths, row count, CRC, payload). kNoMemory: memory for decoding could not be allocated: the image may be intact, and a later call tries again; readers must
// report it as a failure, never as absent rows.
// The callers pass the block's geometry (its byte length and row count), never values read from the image: the shuffle and columns decoders derive the
// slot length from the header's row count, so a count that differs from the block's would decode to permuted rows.
// On kOk raw_out holds expected_raw_length bytes; the block's sequence is stored in *sequence_out when given.
// With `want`, a columns image decodes the rest stream and only the column streams that hold those bytes (or byte 0); the other cells of raw_out
// keep what they held. The other methods decode everything. So a `want` reader reads numbers (and inline strings) only: the text of a string or bytes
// value in the row's tail can lie in bytes another column's stream holds (a wider row's cells), and is then not decoded.
// With `row_limit` (0 = all) a columns image decodes only its first row_limit rows; the other bytes of raw_out keep what they held. The other methods
// decode everything.
[[nodiscard]] DecodeStatus DecodeBlock(const char *image, size_t image_size, uint32_t expected_raw_length, uint32_t expected_row_count, char *raw_out,
                                       uint64_t *sequence_out = nullptr, const CellBytes *want = nullptr, uint32_t row_limit = 0);

// Tests: every DecodeBlock returns kNoMemory while set.
void SetDecoderAllocationFailsForTests(bool fails);

// Whether a block range starts with an image (its first byte).
[[nodiscard]] inline bool LooksFrozen(const char *range_start) { return static_cast<uint8_t>(range_start[0]) == BLOCK_MAGIC; }

// Shared by the methods.
namespace detail {
// Appends the zstd frame of `size` bytes to out. False: no compression context, or zstd failed.
[[nodiscard]] bool AppendZstd(const char *src, size_t size, int level, std::string &out);
// Decompresses exactly raw_size bytes into out: kOk, kCorrupt or kNoMemory.
[[nodiscard]] DecodeStatus Unzstd(const char *src, size_t size, char *out, size_t raw_size);
// Byte b of row r goes to planes[b * rows + r], and back.
void ShuffleBytes(const char *source, size_t rows, size_t length, char *planes);
void UnshuffleBytes(const char *planes, size_t rows, size_t length, char *out);
}  // namespace detail

}  // namespace xstore::frozen
