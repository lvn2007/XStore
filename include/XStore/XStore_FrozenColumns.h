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

namespace xstore::frozen {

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

inline constexpr uint32_t COLUMNS_MAX_ROWS = 65535;

// Appends the column payload of row_count slots of row_length bytes to out. False: the layout does not fit the slot, row_count is 0 or above
// COLUMNS_MAX_ROWS, or zstd failed.
[[nodiscard]] bool EncodeColumns(const char *rows, uint32_t row_count, uint32_t row_length, const ColumnLayout &cells, std::string &out);

// Writes row_count * row_length bytes to rows. kCorrupt: an inconsistent payload. Never reads outside the payload or writes outside rows.
// Allocation failures throw std::bad_alloc (DecodeBlock turns them into kNoMemory).
[[nodiscard]] DecodeStatus DecodeColumns(const char *payload, size_t size, uint32_t row_count, uint32_t row_length, char *rows);

}  // namespace xstore::frozen

namespace xstore::frozen::columns {

enum class Encoding : uint8_t {
    kRaw = 0, kConstant = 1, kRunLength = 2, kDictionary = 3, kDecimalFor = 4, kDecimalDelta = 5, kIntegerFor = 6, kIntegerDelta = 7,
    kShuffledZstd = 8   // the rest stream only
};

// Replaces out with the smallest encoding of `values` (at least one, at most 65535), each `width` (1, 2, 4 or 8) bytes in the slot and read into 64
// bits. Width 1 is constant or raw; the decimal encodings are tried at width 8 only.
[[nodiscard]] Encoding EncodeStream(std::span<const uint64_t> values, unsigned width, std::string &out);

// Decodes values.size() values; only their low `width` bytes are meaningful. False: data is not a stream of this encoding, width and count.
[[nodiscard]] bool DecodeStream(Encoding encoding, std::string_view data, unsigned width, std::span<uint64_t> values);

// The same values written where a block wants them: the low `width` bytes of value i at first + i * stride.
[[nodiscard]] bool DecodeCells(Encoding encoding, std::string_view data, unsigned width, char *first, size_t stride, size_t count);

}  // namespace xstore::frozen::columns
