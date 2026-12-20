#pragma once
// The column method of frozen blocks (docs/superpowers/specs/2026-11-29-frozen-block-methods-design.md, "Columns"). Pure functions over bytes.
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_RowLayout.h"

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace xstore::frozen::columns {

enum class Encoding : uint8_t {
    kRaw = 0, kConstant = 1, kRunLength = 2, kDictionary = 3, kDecimalFor = 4, kDecimalDelta = 5, kIntegerFor = 6, kIntegerDelta = 7,
    kShuffledZstd = 8,   // the rest stream only
    // The four integer and decimal encodings with their residuals Huffman-coded: a code over the bit length of each residual, then its bits below
    // the leading one. Smaller than packed residuals where the values are not uniform (volumes, steps), and a one-column read skips the zstd frame.
    kIntegerForH = 9, kIntegerDeltaH = 10, kDecimalForH = 11, kDecimalDeltaH = 12
};

// What won a column stream's last full search. width 0: no record. offset is filled by EncodeColumns.
struct StreamHint {
    uint32_t bytes = 0;     // output size at that search
    uint32_t count = 0;     // values it was measured on
    uint16_t offset = 0;
    uint8_t width = 0;
    uint8_t encoding = 0;
    uint8_t exponent = 0;   // decimal encodings
};

}  // namespace xstore::frozen::columns

namespace xstore::frozen {

// The records of one database's column streams, by stream index. blocks: blocks encoded with them.
struct ColumnHints {
    std::vector<columns::StreamHint> streams;
    uint32_t blocks = 0;
};

// A fixed-offset cell of a row slot that the column method splits out.
struct ColumnCell {
    uint16_t offset = 0;
    uint8_t width = 0;        // 1, 2, 4 or 8
    bool is_signed = false;   // sign-extended when read, so that differences stay small
};

// Where a database's cells are. typed: the declared columns of width 1, 2, 4 or 8 bytes (inline strings stay in the rest stream). declared: all
// declared columns. Dynamic column k is a type byte at dynamic_start + 9k and an 8-byte value after it, for k < dynamic_capacity.
struct ColumnLayout {
    std::vector<ColumnCell> typed;
    uint16_t declared = 0;
    uint16_t dynamic_start = 0;
    uint16_t dynamic_capacity = 0;
};

[[nodiscard]] ColumnLayout ColumnsOf(const layout::RowLayout &rows);

// Where `column`'s cell is in a slot: its typed cell, or its dynamic type byte and value.
[[nodiscard]] CellBytes BytesOfColumn(const layout::RowLayout &rows, uint32_t column);

inline constexpr uint32_t COLUMNS_MAX_ROWS = 65535;

// Appends the column payload of row_count slots of row_length bytes to out. False: the layout does not fit the slot, row_count is 0 or above
// COLUMNS_MAX_ROWS, or zstd failed. hints: encodings remembered from earlier blocks, used and updated; null searches every stream.
[[nodiscard]] bool EncodeColumns(const char *rows, uint32_t row_count, uint32_t row_length, const ColumnLayout &cells, std::string &out,
                                 ColumnHints *hints = nullptr);

// Writes row_count * row_length bytes to rows. kCorrupt: an inconsistent payload. Never reads outside the payload or writes outside rows.
// Allocation failures throw std::bad_alloc (DecodeBlock turns them into kNoMemory).
// grouped: the payload is GroupColumns' output (the block's FLAG_ZSTD_COLUMNS). With `want` only the groups holding the wanted streams are inflated.
// row_limit (0 = all): only the first row_limit rows are written, the other bytes of rows keep what they held. A stream decodes just its first
// row_limit values, so a read of one row near the start of a block costs a fraction of the whole block; the unread rest is covered by the image CRC.
[[nodiscard]] DecodeStatus DecodeColumns(const char *payload, size_t size, uint32_t row_count, uint32_t row_length, char *rows,
                                         const CellBytes *want = nullptr, bool grouped = false, uint32_t row_limit = 0);

// Rewrites a plain column payload (EncodeColumns' output) with zstd frames over groups of FREEZE_COLUMNS_GROUP_STREAMS streams and over the directory.
// False: the payload is not a valid one for this row length.
[[nodiscard]] bool GroupColumns(const std::string &plain, uint32_t row_length, std::string &out);

}  // namespace xstore::frozen

namespace xstore::frozen::columns {

// Replaces out with the smallest encoding of `values` (at least one, at most 65535), each `width` (1, 2, 4 or 8) bytes in the slot and read into 64
// bits. Width 1 is constant or raw; the decimal encodings are tried at width 8 only. With a hint and !search: only the hinted encoding, unless it
// does not apply or came out much larger than at its search. A search updates the hint.
[[nodiscard]] Encoding EncodeStream(std::span<const uint64_t> values, unsigned width, std::string &out, StreamHint *hint = nullptr,
                                    bool search = true);

// The same values in one named encoding, for tests and tools (the freezer searches). False: the encoding does not apply (not all values equal, no
// decimal form, one residual class only, a width the encoding lacks) or the values are empty or more than 65535.
[[nodiscard]] bool EncodeStreamAs(Encoding encoding, std::span<const uint64_t> values, unsigned width, std::string &out);
// Decodes values.size() values; only their low `width` bytes are meaningful. False: data is not a stream of this encoding, width and count.
// limit: only the first `limit` values are written (the stream's whole length is still checked, except that a Huffman stream's trailing bytes are not).
[[nodiscard]] bool DecodeStream(Encoding encoding, std::string_view data, unsigned width, std::span<uint64_t> values, size_t limit = SIZE_MAX);

// The same values written where a block wants them: the low `width` bytes of value i at first + i * stride (the first `limit` of count values).
[[nodiscard]] bool DecodeCells(Encoding encoding, std::string_view data, unsigned width, char *first, size_t stride, size_t count, size_t limit = SIZE_MAX);

}  // namespace xstore::frozen::columns
