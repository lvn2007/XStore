// The column method of frozen blocks (include/XStore/XStore_FrozenColumns.h): every value-stream encoding restores its values bit for bit.
#include "include/XStore/XStore_FrozenColumns.h"
#include "include/XStore/XStore_Crc32c.h"
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_RowLayout.h"
#include "include/XStore/XStore_Tunables.h"
#include "XStoreTestSupport.h"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <vector>

namespace {
using namespace xstore::frozen;
using columns::Encoding;
using xstore::layout::ColumnSpec;
using xstore::layout::Kind;
using xstore::layout::Storage;
using xstore::layout::RowLayout;

uint64_t Low(uint64_t value, unsigned width) { return width == 8 ? value : value & ((uint64_t{1} << (8 * width)) - 1); }

Encoding RoundTrip(const std::vector<uint64_t> &values, unsigned width) {
    std::string data;
    const Encoding encoding = columns::EncodeStream(values, width, data);
    EXPECT_LE(data.size(), values.size() * width) << "never larger than raw";
    std::vector<uint64_t> back(values.size(), 0x5555555555555555ull);
    EXPECT_TRUE(columns::DecodeStream(encoding, data, width, back)) << "width " << width << " encoding " << static_cast<int>(encoding);
    for (size_t i = 0; i < values.size(); ++i) EXPECT_EQ(Low(back[i], width), Low(values[i], width)) << "value " << i;
    return encoding;
}

uint64_t Bits(double value) { return std::bit_cast<uint64_t>(value); }

TEST(FrozenColumnsTest, ConstantRunsAndDictionary) {
    EXPECT_EQ(RoundTrip(std::vector<uint64_t>(1000, 42), 8), Encoding::kConstant);
    std::vector<uint64_t> runs(1000);
    for (size_t i = 0; i < runs.size(); ++i) runs[i] = 0x1234567890abcdefull * (i / 250 + 1);
    EXPECT_EQ(RoundTrip(runs, 8), Encoding::kRunLength);
    std::mt19937_64 gen(1);
    std::vector<uint64_t> few(2000);
    for (uint64_t &v : few) v = 0x9E3779B97F4A7C15ull * (gen() % 5 + 1);
    EXPECT_EQ(RoundTrip(few, 8), Encoding::kDictionary);
}

TEST(FrozenColumnsTest, DecimalsAreStoredAsScaledIntegers) {
    std::mt19937_64 gen(2);
    std::vector<uint64_t> jumps, walk;
    double price = 100.0;
    for (int i = 0; i < 3000; ++i) {
        jumps.push_back(Bits(static_cast<double>(gen() % 100000) / 100.0));
        price += static_cast<double>(static_cast<int>(gen() % 5) - 2) / 100.0;
        walk.push_back(Bits(std::round(price * 100.0) / 100.0));
    }
    const Encoding jumped = RoundTrip(jumps, 8);
    EXPECT_TRUE(jumped == Encoding::kDecimalFor || jumped == Encoding::kDecimalForH) << static_cast<int>(jumped);
    const Encoding walked = RoundTrip(walk, 8);
    EXPECT_TRUE(walked == Encoding::kDecimalDelta || walked == Encoding::kDecimalFor || walked == Encoding::kDecimalDeltaH || walked == Encoding::kDecimalForH)
        << static_cast<int>(walked);
}

TEST(FrozenColumnsTest, SpecialDoublesAmongDecimalsSurvive) {
    std::vector<uint64_t> values;
    for (int i = 0; i < 800; ++i) values.push_back(Bits(i / 4.0));
    values[3] = Bits(-0.0);
    values[4] = Bits(std::numeric_limits<double>::infinity());
    values[5] = Bits(-std::numeric_limits<double>::infinity());
    values[6] = 0x7ff0000000000001ull;   // a signalling NaN with a payload
    values[7] = 0xfff8000000000123ull;   // a negative quiet NaN with a payload
    values[8] = Bits(std::numeric_limits<double>::denorm_min());
    values[9] = Bits(std::numeric_limits<double>::max());
    values[10] = Bits(1.0 / 3.0);
    values[799] = Bits(-0.0);
    RoundTrip(values, 8);
    values[0] = Bits(-0.0);   // the first value is an exception
    RoundTrip(values, 8);
}

TEST(FrozenColumnsTest, IntegersAtEveryWidthIncludingExtremes) {
    for (const unsigned width : {2u, 4u, 8u}) {
        std::vector<uint64_t> ramp, signed_values, random;
        std::mt19937_64 gen(width);
        for (int i = 0; i < 1500; ++i) {
            ramp.push_back(static_cast<uint64_t>(1000 + i * 3));
            signed_values.push_back(static_cast<uint64_t>(static_cast<int64_t>(static_cast<int>(gen() % 200) - 100)));
            random.push_back(gen());
        }
        RoundTrip(ramp, width);
        RoundTrip(signed_values, width);
        RoundTrip(random, width);
    }
    std::vector<uint64_t> extremes;
    for (int i = 0; i < 100; ++i) {
        extremes.push_back(static_cast<uint64_t>(std::numeric_limits<int64_t>::min()));
        extremes.push_back(static_cast<uint64_t>(std::numeric_limits<int64_t>::max()));
        extremes.push_back(0);
    }
    RoundTrip(extremes, 8);
}

TEST(FrozenColumnsTest, OneByteStreamsAreConstantOrRaw) {
    EXPECT_EQ(RoundTrip(std::vector<uint64_t>(500, 1), 1), Encoding::kConstant);
    std::vector<uint64_t> bytes(500);
    for (size_t i = 0; i < bytes.size(); ++i) bytes[i] = i % 3;
    EXPECT_EQ(RoundTrip(bytes, 1), Encoding::kRaw);
}

TEST(FrozenColumnsTest, EveryCountFromOne) {
    std::mt19937_64 gen(3);
    for (size_t n = 1; n <= 70; ++n) {
        std::vector<uint64_t> values(n);
        for (uint64_t &v : values) v = gen() % 1000;
        RoundTrip(values, 8);
    }
}

TEST(FrozenColumnsTest, EveryBitWidthAtShortAndLongCounts) {
    std::mt19937_64 gen(21);
    for (unsigned bits = 1; bits <= 64; ++bits) {   // 56 and 57 are on either side of the one-load unpacking
        for (const size_t n : {size_t{2}, size_t{9}, size_t{300}}) {
            std::vector<uint64_t> values(n);
            for (uint64_t &v : values) v = bits == 64 ? gen() : gen() & ((uint64_t{1} << bits) - 1);
            values[0] = 0;
            values[1] = bits == 64 ? ~uint64_t{0} : (uint64_t{1} << bits) - 1;   // the range needs every bit
            RoundTrip(values, 8);
        }
    }
}

// A value of a long-tailed distribution (a volume): mostly small, sometimes ten times the mean.
uint64_t LongTailed(std::mt19937_64 &gen, double mean) {
    return static_cast<uint64_t>(-std::log(static_cast<double>(gen() >> 11) * (1.0 / 9007199254740992.0) + 1e-12) * mean);
}

TEST(FrozenColumnsTest, EveryEncodingRoundTripsEveryShapeOfValues) {
    constexpr size_t COUNT = 300;
    std::mt19937_64 gen(31);
    struct Shape {
        const char *name;
        std::vector<uint64_t> values;
    };
    std::vector<Shape> shapes;
    const auto add = [&](const char *name, auto value) {
        std::vector<uint64_t> values(COUNT);
        for (size_t i = 0; i < COUNT; ++i) values[i] = value(i, i == 0 ? uint64_t{0} : values[i - 1]);
        shapes.push_back({name, std::move(values)});
    };
    add("constant", [](size_t, uint64_t) { return uint64_t{77}; });
    add("ramp", [](size_t i, uint64_t) { return 1000 + 3 * i; });
    add("counter", [&](size_t i, uint64_t before) { return i == 0 ? uint64_t{5000} : before + 1 + gen() % 18; });
    add("signed steps", [&](size_t i, uint64_t before) { return i == 0 ? uint64_t{200} : before + (gen() % 7) - 3; });
    add("long tailed", [&](size_t, uint64_t) { return LongTailed(gen, 300); });
    add("few values", [&](size_t, uint64_t) { return gen() % 5 * 11; });
    add("runs", [](size_t i, uint64_t) { return i / 40 * 17; });
    add("wide random", [&](size_t, uint64_t) { return gen(); });
    add("extremes", [](size_t i, uint64_t) {
        return static_cast<uint64_t>(i % 2 == 0 ? std::numeric_limits<int64_t>::min() : std::numeric_limits<int64_t>::max());
    });
    add("decimal walk", [&](size_t i, uint64_t before) {
        return i == 0 ? Bits(100.0) : Bits(std::round((std::bit_cast<double>(before) + static_cast<double>(static_cast<int>(gen() % 9) - 4) / 100.0) * 100.0) / 100.0);
    });
    add("decimal tail", [&](size_t, uint64_t) { return Bits(static_cast<double>(LongTailed(gen, 300)) / 100.0); });
    add("decimal runs", [](size_t i, uint64_t) { return Bits(static_cast<double>(i / 60) * 0.5); });

    std::array<int, 13> accepted{};
    for (const Shape &shape : shapes) {
        for (const unsigned width : {1u, 2u, 4u, 8u}) {
            std::vector<uint64_t> values = shape.values;
            for (uint64_t &v : values) v = Low(v, width);
            for (int e = 0; e <= 12; ++e) {
                const Encoding encoding = static_cast<Encoding>(e);
                std::string data;
                if (!columns::EncodeStreamAs(encoding, values, width, data)) continue;
                ++accepted[e];
                SCOPED_TRACE(testing::Message() << shape.name << ", width " << width << ", encoding " << e);
                std::vector<uint64_t> back(COUNT, 0x5555555555555555ull);
                ASSERT_TRUE(columns::DecodeStream(encoding, data, width, back));
                const size_t stride = width + 5;
                std::vector<char> cells((COUNT - 1) * stride + width, '\x5a');
                ASSERT_TRUE(columns::DecodeCells(encoding, data, width, cells.data(), stride, COUNT));
                for (size_t i = 0; i < COUNT; ++i) {
                    uint64_t cell = 0;
                    std::memcpy(&cell, cells.data() + i * stride, width);
                    ASSERT_EQ(Low(back[i], width), values[i]) << "stream value " << i;
                    ASSERT_EQ(cell, values[i]) << "cell " << i;
                }
                // A prefix read: the first `limit` values come out as in the full read and nothing after them is written.
                for (const size_t limit : {size_t{0}, size_t{1}, size_t{2}, COUNT / 3, COUNT / 2, COUNT - 1, COUNT}) {
                    SCOPED_TRACE(testing::Message() << "limit " << limit);
                    std::vector<uint64_t> prefix(COUNT, 0x5555555555555555ull);
                    ASSERT_TRUE(columns::DecodeStream(encoding, data, width, prefix, limit));
                    std::vector<char> prefix_cells((COUNT - 1) * stride + width, '\x5a');
                    ASSERT_TRUE(columns::DecodeCells(encoding, data, width, prefix_cells.data(), stride, COUNT, limit));
                    for (size_t i = 0; i < COUNT; ++i) {
                        uint64_t cell = 0;
                        std::memcpy(&cell, prefix_cells.data() + i * stride, width);
                        if (i < limit) {
                            ASSERT_EQ(Low(prefix[i], width), values[i]) << "stream value " << i;
                            ASSERT_EQ(cell, values[i]) << "cell " << i;
                        } else {
                            ASSERT_EQ(prefix[i], 0x5555555555555555ull) << "stream value " << i << " was written";
                            ASSERT_EQ(cell & ((width == 8 ? ~uint64_t{0} : (uint64_t{1} << (8 * width)) - 1)),
                                      0x5a5a5a5a5a5a5a5aull & (width == 8 ? ~uint64_t{0} : (uint64_t{1} << (8 * width)) - 1))
                                << "cell " << i << " was written";
                        }
                    }
                }
            }
        }
    }
    for (int e = 0; e <= 12; ++e) {
        if (e != static_cast<int>(Encoding::kShuffledZstd)) EXPECT_GT(accepted[e], 0) << "encoding " << e << " was never exercised";
    }
    EXPECT_EQ(accepted[static_cast<int>(Encoding::kShuffledZstd)], 0) << "the rest stream's encoding is not a value stream's";
}

TEST(FrozenColumnsTest, HuffmanResidualsBeatPackedOnesOnALongTailAndTheSearchTakesThem) {
    std::mt19937_64 gen(41);
    std::vector<uint64_t> volumes(500);
    for (uint64_t &v : volumes) v = LongTailed(gen, 300);
    std::string packed, coded;
    ASSERT_TRUE(columns::EncodeStreamAs(Encoding::kIntegerFor, volumes, 8, packed));
    ASSERT_TRUE(columns::EncodeStreamAs(Encoding::kIntegerForH, volumes, 8, coded));
    EXPECT_LT(coded.size(), packed.size() * 92 / 100) << "the code over bit lengths follows the tail where fixed width pays for the longest value";
    std::string found;
    const Encoding chosen = columns::EncodeStream(volumes, 8, found);
    EXPECT_GE(static_cast<int>(chosen), static_cast<int>(Encoding::kIntegerForH)) << static_cast<int>(chosen);
    EXPECT_LE(found.size(), coded.size());
    // One residual class only has nothing to code: the packed encoding stays the answer, and the Huffman one declines.
    std::string unused;
    EXPECT_FALSE(columns::EncodeStreamAs(Encoding::kIntegerForH, std::vector<uint64_t>(50, 9), 8, unused)) << "constant: one class";
    EXPECT_TRUE(columns::EncodeStreamAs(Encoding::kIntegerForH, std::vector<uint64_t>{4, 4, 4, 4, 4, 4, 5}, 8, unused)) << "two classes";
}

TEST(FrozenColumnsTest, RunValuesAreKeptAsASmallSubStreamNotEightBytesEach) {
    std::vector<uint64_t> runs(500);
    for (size_t i = 0; i < runs.size(); ++i) runs[i] = Bits(static_cast<double>(i / 50 % 4) * 0.25);   // ten runs
    std::string data;
    ASSERT_TRUE(columns::EncodeStreamAs(Encoding::kRunLength, runs, 8, data));
    EXPECT_LT(data.size(), 48u) << "u16 count, ten one-byte lengths, the values as a decimal sub-stream";
    std::vector<uint64_t> back(runs.size());
    ASSERT_TRUE(columns::DecodeStream(Encoding::kRunLength, data, 8, back));
    EXPECT_EQ(back, runs);
}

TEST(FrozenColumnsTest, StepsInOneDirectionDoNotPayForTheZigzagBit) {
    std::mt19937_64 gen(43);
    std::vector<uint64_t> counter(500);
    counter[0] = 29899859;
    for (size_t i = 1; i < counter.size(); ++i) counter[i] = counter[i - 1] + 1 + gen() % 18;   // steps 1..18: 5 bits once the smallest step is taken off
    std::string data;
    ASSERT_TRUE(columns::EncodeStreamAs(Encoding::kIntegerDelta, counter, 8, data));
    EXPECT_LT(data.size(), 500u * 5 / 8 + 24) << "zigzag would need 6 bits a step";
    std::vector<uint64_t> back(counter.size());
    ASSERT_TRUE(columns::DecodeStream(Encoding::kIntegerDelta, data, 8, back));
    EXPECT_EQ(back, counter);
}

// A Huffman stream is [bits][varint base][class count][nibble code lengths][bit stream]; the tables below are hand-damaged.
TEST(FrozenColumnsTest, DamagedHuffmanTablesAreRefused) {
    std::mt19937_64 gen(47);
    std::vector<uint64_t> volumes(300);
    for (uint64_t &v : volumes) v = LongTailed(gen, 300);
    std::string data;
    ASSERT_TRUE(columns::EncodeStreamAs(Encoding::kIntegerForH, volumes, 8, data));
    size_t classes_at = 1;
    while ((static_cast<uint8_t>(data[classes_at]) & 0x80) != 0) ++classes_at;   // the base's varint
    ++classes_at;
    const size_t classes = static_cast<uint8_t>(data[classes_at]);
    ASSERT_GE(classes, 3u);
    std::vector<uint64_t> back(volumes.size());
    ASSERT_TRUE(columns::DecodeStream(Encoding::kIntegerForH, data, 8, back));
    const auto refused = [&](const std::string &damaged) { return !columns::DecodeStream(Encoding::kIntegerForH, damaged, 8, back); };
    std::string over = data;   // every class at length 1: more code space than there is
    for (size_t i = 0; i < (classes + 1) / 2; ++i) over[classes_at + 1 + i] = static_cast<char>(0x11);
    EXPECT_TRUE(refused(over)) << "over-subscribed";
    std::string long_codes = data;   // lengths of 15
    for (size_t i = 0; i < (classes + 1) / 2; ++i) long_codes[classes_at + 1 + i] = static_cast<char>(0xff);
    EXPECT_TRUE(refused(long_codes)) << "lengths beyond the limit";
    std::string none = data;
    none[classes_at] = 0;
    EXPECT_TRUE(refused(none)) << "no classes";
    std::string many = data;
    many[classes_at] = static_cast<char>(66);
    EXPECT_TRUE(refused(many)) << "more classes than a 64-bit value has";
    std::string unused = data;   // every length zero: no code at all
    for (size_t i = 0; i < (classes + 1) / 2; ++i) unused[classes_at + 1 + i] = 0;
    EXPECT_TRUE(refused(unused)) << "no code";
    EXPECT_TRUE(refused(data + std::string(1, '\0'))) << "a byte more than the bits need";
}

TEST(FrozenColumnsTest, AStreamOfTheWrongLengthIsRefused) {
    std::vector<uint64_t> values(400);
    for (size_t i = 0; i < values.size(); ++i) values[i] = i;
    std::string data;
    const Encoding encoding = columns::EncodeStream(values, 8, data);
    std::vector<uint64_t> back(values.size());
    EXPECT_FALSE(columns::DecodeStream(encoding, std::string_view(data).substr(0, data.size() - 1), 8, back));
    EXPECT_FALSE(columns::DecodeStream(encoding, data + "x", 8, back));
    for (int e = 0; e <= 12; ++e) EXPECT_FALSE(columns::DecodeStream(static_cast<Encoding>(e), "", 8, back)) << "empty, encoding " << e;
    EXPECT_FALSE(columns::DecodeStream(static_cast<Encoding>(13), data, 8, back)) << "no such encoding";
}

TEST(FrozenColumnsTest, AnUnsupportedWidthIsRefused) {
    std::vector<uint64_t> back(4, 7);
    for (const unsigned width : {0u, 3u, 5u, 16u}) {
        const std::string data(width, 'x');   // the length a constant stream of this width would have
        EXPECT_FALSE(columns::DecodeStream(Encoding::kConstant, data, width, back)) << "width " << width;
        EXPECT_FALSE(columns::DecodeCells(Encoding::kConstant, data, width, reinterpret_cast<char *>(back.data()), sizeof(uint64_t), back.size()))
            << "width " << width;
    }
    EXPECT_EQ(back, std::vector<uint64_t>(4, 7)) << "nothing written";
}

const std::vector<ColumnSpec> EVERY_CLASS = {
    {Kind::kDouble, Storage::kDefault, 0},  {Kind::kFloat, Storage::kDefault, 0},   {Kind::kInt64, Storage::kDefault, 0},
    {Kind::kUint64, Storage::kDefault, 0},  {Kind::kInt32, Storage::kDefault, 0},   {Kind::kUint32, Storage::kDefault, 0},
    {Kind::kBool, Storage::kDefault, 0},    {Kind::kInt32, Storage::kInt8, 0},      {Kind::kInt32, Storage::kInt16, 0},
    {Kind::kUint32, Storage::kUint8, 0},    {Kind::kUint32, Storage::kUint16, 0},   {Kind::kString, Storage::kInlineString, 12},
    {Kind::kString, Storage::kDefault, 0}};

XStore_Proto::RowData EveryClassRow(uint64_t i, size_t extra_columns) {
    using xstore_test::FBool;
    using xstore_test::FDouble;
    using xstore_test::FInt64;
    using xstore_test::FString;
    using xstore_test::FUInt64;
    XStore_Proto::FData f_float, f_i32, f_u32, f_i8, f_i16, f_u8, f_u16;
    f_float.set_floatdata(static_cast<float>(i % 17) / 4.0f);
    f_i32.set_int32data(-static_cast<int>(i % 900));
    f_u32.set_uint32data(static_cast<uint32_t>(i * 7));
    f_i8.set_int32data(static_cast<int>(i % 100) - 50);
    f_i16.set_int32data(static_cast<int>(i % 3000) - 1500);
    f_u8.set_uint32data(static_cast<uint32_t>(i % 200));
    f_u16.set_uint32data(static_cast<uint32_t>(i % 40000));
    std::vector<XStore_Proto::FData> f = {FDouble(static_cast<double>(i % 500) / 100.0), f_float, FInt64(-static_cast<int64_t>(i)), FUInt64(i / 3),
                                          f_i32, f_u32, FBool(i % 2 == 0), f_i8, f_i16, f_u8, f_u16,
                                          FString("n" + std::to_string(i % 9)), FString(std::string(i % 20, 'x'))};
    if (i % 11 == 0) f[0] = XStore_Proto::FData();   // nulls
    for (size_t c = 0; c < extra_columns; ++c) {      // dynamic columns whose type changes from row to row
        if (i % 3 == 0) f.push_back(FDouble(static_cast<double>(i + c)));
        else if (i % 3 == 1) f.push_back(FInt64(static_cast<int64_t>(i * c)));
        else f.push_back(FString("dyn" + std::to_string(i % 5)));
    }
    return xstore_test::MakeRow(f);
}

enum class Holes { kNone, kSome, kLeading, kAllButOne };

std::string Block(const RowLayout &layout, size_t rows, size_t dynamic_columns, Holes holes) {
    std::string block(rows * layout.RowLength(), '\0');
    for (size_t i = 0; i < rows; ++i) {
        if (holes == Holes::kSome && i % 7 == 3) continue;
        if (holes == Holes::kLeading && i < rows / 3) continue;
        if (holes == Holes::kAllButOne && i != rows / 2) continue;
        const auto packed = layout.PackFromRowData(EveryClassRow(i, i % 4 == 0 ? 0 : dynamic_columns), block.data() + i * layout.RowLength());
        EXPECT_TRUE(packed.Ok()) << xstore::layout::DescribePackResult(packed);
    }
    return block;
}

RowLayout MakeLayout(const std::vector<ColumnSpec> &schema, size_t row_length) {
    std::string error;
    auto layout = RowLayout::Make(schema, row_length, &error);
    EXPECT_TRUE(layout.has_value()) << error;
    return *layout;
}

// Encodes through the public block interface, decodes, compares; returns the image size.
size_t BlockRoundTrip(const std::string &raw, uint32_t rows, const ColumnLayout &columns) {
    std::string image;
    EXPECT_TRUE(EncodeBlock(Method::kColumns, raw.data(), static_cast<uint32_t>(raw.size()), rows, 4, &columns, image));
    std::string back(raw.size(), '\x7f');
    EXPECT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), rows, back.data()), DecodeStatus::kOk);
    EXPECT_EQ(back, raw);
    return image.size();
}

TEST(FrozenColumnsTest, AColumnImageCarriesVersion2AndVersion1IsRefused) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    const std::string raw = Block(layout, 300, 0, Holes::kNone);
    std::string image;
    ASSERT_TRUE(EncodeBlock(Method::kColumns, raw.data(), static_cast<uint32_t>(raw.size()), 300, 4, &columns, image));
    EXPECT_EQ(static_cast<uint8_t>(image[offsetof(BlockHeader, version)]), COLUMNS_BLOCK_VERSION);
    std::string back(raw.size(), '\0');
    ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), 300, back.data()), DecodeStatus::kOk);
    const auto forged = [&](uint8_t version) {   // the version changed and the CRC redone, so that only the version check can refuse it
        std::string copy = image;
        copy[offsetof(BlockHeader, version)] = static_cast<char>(version);
        std::memset(copy.data() + offsetof(BlockHeader, crc), 0, sizeof(uint32_t));
        const uint32_t crc = Crc32c(copy.data(), copy.size());
        std::memcpy(copy.data() + offsetof(BlockHeader, crc), &crc, sizeof crc);
        return DecodeBlock(copy.data(), copy.size(), static_cast<uint32_t>(raw.size()), 300, back.data());
    };
    EXPECT_EQ(forged(COLUMNS_BLOCK_VERSION), DecodeStatus::kOk) << "the resealing itself must be right";
    EXPECT_EQ(forged(BLOCK_VERSION), DecodeStatus::kCorrupt) << "an image from before the stream formats changed";
    EXPECT_EQ(forged(COLUMNS_BLOCK_VERSION + 1), DecodeStatus::kCorrupt);
}

TEST(FrozenColumnsTest, ABlockReadWithARowLimitDecodesOnlyThoseRows) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    constexpr uint32_t ROWS = 300;
    const size_t row_length = layout.RowLength();
    for (const Holes holes : {Holes::kNone, Holes::kSome, Holes::kLeading, Holes::kAllButOne}) {
        const std::string raw = Block(layout, ROWS, 4, holes);
        ASSERT_EQ(raw.size(), size_t{ROWS} * row_length);
        std::string image;
        ASSERT_TRUE(EncodeBlock(Method::kColumns, raw.data(), static_cast<uint32_t>(raw.size()), ROWS, 4, &columns, image));
        for (const uint32_t limit : {1u, 2u, 17u, ROWS / 2, ROWS - 1, ROWS}) {
            SCOPED_TRACE(testing::Message() << "holes " << static_cast<int>(holes) << ", limit " << limit);
            std::string back(raw.size(), '\xa5');
            ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), ROWS, back.data(), nullptr, nullptr, limit), DecodeStatus::kOk);
            EXPECT_EQ(back.compare(0, limit * row_length, raw, 0, limit * row_length), 0) << "the rows read are those of the whole decode";
            for (size_t i = limit * row_length; i < back.size(); ++i) ASSERT_EQ(back[i], '\xa5') << "byte " << i << " past the limit was written";
        }
        std::string whole(raw.size(), '\0');   // 0 = every row, as before
        ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), ROWS, whole.data()), DecodeStatus::kOk);
        EXPECT_EQ(whole, raw);
    }
}

TEST(FrozenColumnsTest, ColumnsOfTakesTheFixedCellsAndLeavesInlineStrings) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    EXPECT_EQ(columns.declared, EVERY_CLASS.size());
    EXPECT_EQ(columns.typed.size(), EVERY_CLASS.size() - 1) << "all but the inline string";
    EXPECT_EQ(columns.dynamic_start, layout.DynamicStart());
    EXPECT_EQ(columns.dynamic_capacity, (256 - layout.DynamicStart()) / RowLayout::DYNAMIC_CELL_BYTES);
}

TEST(FrozenColumnsTest, TypedRowsWithTailsAndDynamicColumnsRoundTrip) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    for (const Holes holes : {Holes::kNone, Holes::kSome, Holes::kLeading, Holes::kAllButOne}) {
        for (const size_t dynamic_columns : {size_t{0}, size_t{4}}) {
            const std::string raw = Block(layout, 1000, dynamic_columns, holes);
            EXPECT_LT(BlockRoundTrip(raw, 1000, ColumnsOf(layout)), raw.size() / 2);
        }
    }
}

TEST(FrozenColumnsTest, DynamicOnlyRowsAtSeveralRowLengths) {
    for (const auto &[row_length, columns_per_row] : std::vector<std::pair<size_t, size_t>>{{1408, 128}, {48, 5}, {16, 1}}) {
        const RowLayout layout = MakeLayout({}, row_length);
        const size_t rows = 600;
        std::string raw(rows * row_length, '\0');
        for (size_t i = 0; i < rows; ++i) {
            std::vector<XStore_Proto::FData> f;
            for (size_t c = 0; c < columns_per_row; ++c) f.push_back(xstore_test::FDouble(static_cast<double>((i + c) % 300) / 10.0));
            ASSERT_TRUE(layout.PackFromRowData(xstore_test::MakeRow(f), raw.data() + i * row_length).Ok());
        }
        EXPECT_LT(BlockRoundTrip(raw, rows, ColumnsOf(layout)), raw.size() / 2) << row_length;
    }
}

TEST(FrozenColumnsTest, AHoleWithBytesInItIsRestoredAsItWas) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    std::string raw = Block(layout, 400, 2, Holes::kSome);
    raw[3 * 256 + 200] = 'J';   // row 3 is a hole: marker 0, but not all zero
    BlockRoundTrip(raw, 400, ColumnsOf(layout));
}

TEST(FrozenColumnsTest, ArbitraryBytesRoundTrip) {
    std::mt19937_64 gen(9);
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    std::string raw(300 * 256, '\0');
    for (char &c : raw) c = static_cast<char>(gen());
    for (size_t r = 0; r < 300; ++r) raw[r * 256] = static_cast<char>(r % 3);   // markers 0, 1 and 2
    BlockRoundTrip(raw, 300, ColumnsOf(layout));
}

// Every column of every row reads the same from a one-column decode as from the rows that were encoded; other cells are not written. The text of a
// string kept in the row's tail is not promised: a wider row's cells share those bytes, and their streams are skipped.
TEST(FrozenColumnsTest, DecodingOneColumnGivesThatColumnAndTheRowHeader) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout cells = ColumnsOf(layout);
    const size_t length = layout.RowLength(), dynamic = 3;
    const uint32_t rows = 400;
    for (const Holes holes : {Holes::kNone, Holes::kSome, Holes::kLeading}) {
        const std::string raw = Block(layout, rows, dynamic, holes);
        std::string image;
        ASSERT_TRUE(EncodeBlock(Method::kColumns, raw.data(), static_cast<uint32_t>(raw.size()), rows, 4, &cells, image));
        for (uint32_t column = 0; column < layout.TypedColumns() + dynamic + 1; ++column) {
            const CellBytes want = BytesOfColumn(layout, column);
            std::string back(raw.size(), '\x7f');
            ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), rows, back.data(), nullptr, &want), DecodeStatus::kOk);
            for (size_t r = 0; r < rows; ++r) {
                const char *a = raw.data() + r * length, *b = back.data() + r * length;
                ASSERT_EQ(std::memcmp(b, a, RowLayout::HEADER_BYTES), 0) << "column " << column << " row " << r;
                xstore::layout::Cell expected, got;
                const bool present = layout.Load(a, column, &expected);
                ASSERT_EQ(layout.Load(b, column, &got), present) << "column " << column << " row " << r;
                if (!present) continue;
                ASSERT_EQ(got.kind, expected.kind) << "column " << column << " row " << r;
                ASSERT_EQ(got.raw, expected.raw) << "column " << column << " row " << r;
                const bool inline_text = column < layout.TypedColumns() && layout.Typed()[column].cls == xstore::layout::Cls::kInline;
                if ((expected.kind == Kind::kString || expected.kind == Kind::kBytes) && !inline_text) {
                    ASSERT_EQ(got.text.size(), expected.text.size()) << "column " << column << " row " << r;
                } else {
                    ASSERT_EQ(got.text, expected.text) << "column " << column << " row " << r;
                }
            }
            if (column == 0 && holes == Holes::kNone) {
                const CellBytes other = BytesOfColumn(layout, 1);
                EXPECT_EQ(back.substr(other.offset, other.width), std::string(other.width, '\x7f')) << "column 1 was not asked for";
            }
        }
    }
}

TEST(FrozenColumnsTest, TheColumnMethodRefusesWhatItCannotHold) {
    const RowLayout layout = MakeLayout({}, 16);
    const ColumnLayout columns = ColumnsOf(layout);
    std::string image;
    const std::string many(size_t{16} * 65536, '\0');
    EXPECT_FALSE(EncodeBlock(Method::kColumns, many.data(), static_cast<uint32_t>(many.size()), 65536, 1, &columns, image));
    EXPECT_FALSE(EncodeBlock(Method::kColumns, many.data(), 160, 10, 1, nullptr, image)) << "no layout";
    const ColumnLayout wider = ColumnsOf(MakeLayout(EVERY_CLASS, 256));
    EXPECT_FALSE(EncodeBlock(Method::kColumns, many.data(), 160, 10, 1, &wider, image)) << "cells past the slot";
}

// Hole substitution is exact only while byte 0 (the row marker) is in the rest stream: with a cell over it, a hole would borrow a live marker.
TEST(FrozenColumnsTest, HolesSurviveALayoutWhoseCellHoldsTheMarker) {
    constexpr size_t ROWS = 8, LENGTH = 16;
    std::string raw(ROWS * LENGTH, '\0');
    raw[5 * LENGTH] = static_cast<char>(RowLayout::MARKER);   // the one live row
    raw[5 * LENGTH + 1] = 1;                                  // its column count
    raw[5 * LENGTH + 3] = 'v';
    raw[5 * LENGTH + 12] = 'w';
    {
        SCOPED_TRACE("a typed cell at offset 0");
        BlockRoundTrip(raw, ROWS, ColumnLayout{{{0, 1, false}}, 1, 1, 0});
    }
    {
        SCOPED_TRACE("dynamic columns from offset 0");
        BlockRoundTrip(raw, ROWS, ColumnLayout{{}, 0, 0, 1});
    }
}

// Recomputes compressed_length (the payload now present) and the CRC, so that damage reaches the decoders.
void Reseal(std::string &image) {
    const uint32_t length = static_cast<uint32_t>(image.size() - BLOCK_HEADER_BYTES);
    std::memcpy(image.data() + offsetof(BlockHeader, compressed_length), &length, sizeof length);
    std::memset(image.data() + offsetof(BlockHeader, crc), 0, sizeof(uint32_t));
    const uint32_t crc = Crc32c(image.data(), image.size());
    std::memcpy(image.data() + offsetof(BlockHeader, crc), &crc, sizeof crc);
}

// Exact-size buffers, so that AddressSanitizer sees any access outside them.
DecodeStatus DecodeDamaged(const std::string &image, uint32_t raw_length, uint32_t rows) {
    const std::vector<char> in(image.begin(), image.end());
    std::vector<char> out(raw_length);
    const DecodeStatus status = DecodeBlock(in.data(), in.size(), raw_length, rows, out.data());
    EXPECT_TRUE(status == DecodeStatus::kOk || status == DecodeStatus::kCorrupt) << static_cast<int>(status);
    return status;
}

TEST(FrozenColumnsTest, DamagedImagesOfEveryMethodAreRefusedOrDecodedButNeverCrash) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    constexpr uint32_t ROWS = 500;
    const std::string raw = Block(layout, ROWS, 3, Holes::kSome);
    const uint32_t raw_length = static_cast<uint32_t>(raw.size());
    std::mt19937_64 gen(17);
    for (const Method method : METHODS) {
        std::string good;
        ASSERT_TRUE(EncodeBlock(method, raw.data(), raw_length, ROWS, 1, &columns, good));
        std::string resealed = good;
        Reseal(resealed);
        ASSERT_EQ(resealed, good);   // otherwise every damaged image would be refused by its CRC and never reach a decoder
        for (int trial = 0; trial < 4000; ++trial) {
            std::string image = good;
            const size_t payload = image.size() - BLOCK_HEADER_BYTES;
            bool other_row_count = false;
            switch (gen() % 4) {
                case 0:   // a few flipped bytes, most of them in the directory at the start of the payload
                    for (int k = 0; k < 1 + static_cast<int>(gen() % 4); ++k) {
                        const size_t span = gen() % 2 == 0 ? std::min<size_t>(payload, 200) : payload;
                        image[BLOCK_HEADER_BYTES + gen() % span] ^= static_cast<char>(1 + gen() % 255);
                    }
                    break;
                case 1: image.resize(BLOCK_HEADER_BYTES + gen() % payload); break;
                case 2: image += std::string(1 + gen() % 40, static_cast<char>(gen())); break;
                default: {   // another row count
                    const uint32_t rows = static_cast<uint32_t>(gen() % 2 == 0 ? gen() % 70000 : raw_length / (1 + gen() % 512));
                    std::memcpy(image.data() + offsetof(BlockHeader, row_count), &rows, sizeof rows);
                    other_row_count = rows != ROWS;
                }
            }
            Reseal(image);
            const DecodeStatus status = DecodeDamaged(image, raw_length, ROWS);
            if (other_row_count) EXPECT_EQ(status, DecodeStatus::kCorrupt) << "a row count that is not the block's";
        }
    }
}

TEST(FrozenColumnsTest, ADecoderAllocationFailureIsNotCorruption) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    const std::string raw = Block(layout, 100, 0, Holes::kNone);
    std::string image, back(raw.size(), '\0');
    ASSERT_TRUE(EncodeBlock(Method::kColumns, raw.data(), static_cast<uint32_t>(raw.size()), 100, 1, &columns, image));
    SetDecoderAllocationFailsForTests(true);
    EXPECT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), 100, back.data()), DecodeStatus::kNoMemory);
    SetDecoderAllocationFailsForTests(false);
}

// A compressible column payload is kept as zstd frames over groups of streams (FLAG_ZSTD_COLUMNS) and every read path decodes it; the flag is refused on
// the other methods.
TEST(FrozenColumnsTest, AZstdFrameOverTheColumnPayloadRoundTripsAndOnlyColumnsMayCarryTheFlag) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    const uint32_t rows = 400;
    const std::string raw = Block(layout, rows, 3, Holes::kSome);
    std::string image;
    ASSERT_TRUE(EncodeBlock(Method::kColumns, raw.data(), static_cast<uint32_t>(raw.size()), rows, 4, &columns, image));
    BlockHeader header;
    std::memcpy(&header, image.data(), sizeof header);
    ASSERT_EQ(header.flags, FLAG_ZSTD_COLUMNS) << "this block's streams repeat across columns";
    const CellBytes want = BytesOfColumn(layout, 1);
    std::string back(raw.size(), '\x7f');
    ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), rows, back.data(), nullptr, &want), DecodeStatus::kOk);
    EXPECT_TRUE(KnownFlags(static_cast<uint8_t>(Method::kColumns), FLAG_ZSTD_COLUMNS));
    EXPECT_FALSE(KnownFlags(static_cast<uint8_t>(Method::kShuffle), FLAG_ZSTD_COLUMNS));
    EXPECT_FALSE(KnownFlags(static_cast<uint8_t>(Method::kColumns), 0x80));
    // The same flag under another method's codec byte: refused by the flag rule (checked before the CRC).
    header.codec = static_cast<uint8_t>(Method::kShuffle);
    std::string forged = image;
    std::memcpy(forged.data(), &header, sizeof header);
    EXPECT_NE(DecodeBlock(forged.data(), forged.size(), static_cast<uint32_t>(raw.size()), rows, back.data()), DecodeStatus::kOk);
}

// The grouped payload decodes to the same rows as the plain one (whole block and one column), and a cut or flipped one never reads outside its bytes.
TEST(FrozenColumnsTest, AGroupedPayloadDecodesLikeThePlainOneAndHostileBytesStayInBounds) {
    const RowLayout layout = MakeLayout(EVERY_CLASS, 256);
    const ColumnLayout cells = ColumnsOf(layout);
    const uint32_t rows = 300, length = static_cast<uint32_t>(layout.RowLength());
    const std::string raw = Block(layout, rows, 3, Holes::kSome);
    std::string plain, grouped;
    ASSERT_TRUE(EncodeColumns(raw.data(), rows, length, cells, plain));
    ASSERT_TRUE(GroupColumns(plain, length, grouped));
    EXPECT_LT(grouped.size(), plain.size());
    std::string back(raw.size(), '\x7f'), back_plain(raw.size(), '\x7f');
    ASSERT_EQ(DecodeColumns(grouped.data(), grouped.size(), rows, length, back.data(), nullptr, true), DecodeStatus::kOk);
    ASSERT_EQ(DecodeColumns(plain.data(), plain.size(), rows, length, back_plain.data()), DecodeStatus::kOk);
    EXPECT_EQ(back, raw);
    EXPECT_EQ(back, back_plain);
    for (uint32_t column = 0; column < layout.TypedColumns() + 3; ++column) {
        const CellBytes want = BytesOfColumn(layout, column);
        std::string one(raw.size(), '\x7f'), one_plain(raw.size(), '\x7f');
        ASSERT_EQ(DecodeColumns(grouped.data(), grouped.size(), rows, length, one.data(), &want, true), DecodeStatus::kOk) << column;
        ASSERT_EQ(DecodeColumns(plain.data(), plain.size(), rows, length, one_plain.data(), &want), DecodeStatus::kOk) << column;
        EXPECT_EQ(one, one_plain) << "column " << column;
    }
    // Every shorter prefix is refused (the lengths in the directory and the table must add up exactly).
    for (size_t cut = 0; cut < grouped.size(); ++cut) {
        std::string out(raw.size(), '\0');
        EXPECT_NE(DecodeColumns(grouped.data(), cut, rows, length, out.data(), nullptr, true), DecodeStatus::kOk) << "cut at " << cut;
    }
    // A flipped byte decodes (it hit data a stream carries as it is), or is refused; it never crashes or leaves the buffers.
    std::mt19937_64 gen(41);
    for (int round = 0; round < 3000; ++round) {
        std::string hostile = grouped;
        hostile[gen() % hostile.size()] ^= static_cast<char>(1u << (gen() % 8));
        std::string out(raw.size(), '\0');
        (void)DecodeColumns(hostile.data(), hostile.size(), rows, length, out.data(), nullptr, true);
    }
}

// Inside an image a cell decoder that reads past its stream still reads the image, so each stream decoder is also driven alone, with buffers of exactly
// the stream's and the cells' sizes. EncodeStream never picks kShuffledZstd (the rest stream only, decoded by DecodeColumns).
TEST(FrozenColumnsTest, TruncatedAndFlippedStreamsOfEveryEncodingStayInBounds) {
    constexpr size_t COUNT = 200;
    struct Case {
        Encoding encoding;
        unsigned width;
        std::vector<uint64_t> values;
    };
    std::mt19937_64 gen(23);
    const auto make = [](auto value) {
        std::vector<uint64_t> values(COUNT);
        for (size_t i = 0; i < COUNT; ++i) values[i] = value(i);
        return values;
    };
    const auto runs = [](size_t i) { return 0x1234567890abcdefull * (i / 50 + 1); };
    const auto few = [&gen](size_t) { return 0x9E3779B97F4A7C15ull * (gen() % 5 + 1); };
    const auto decimal = [](size_t i, double value) { return Bits(i % 17 == 5 ? 1.0 / 3.0 : value); };   // with a list of exceptions
    const std::vector<Case> cases = {
        {Encoding::kRaw, 1, make([](size_t i) { return i % 3; })},
        {Encoding::kRaw, 8, make([&gen](size_t) { return gen(); })},
        {Encoding::kConstant, 4, make([](size_t) { return uint64_t{42}; })},
        {Encoding::kRunLength, 2, make(runs)},
        {Encoding::kRunLength, 8, make(runs)},
        {Encoding::kDictionary, 4, make(few)},
        {Encoding::kDictionary, 8, make(few)},
        {Encoding::kDecimalFor, 8, make([&](size_t i) { return decimal(i, static_cast<double>(gen() % 100000) / 100.0); })},
        {Encoding::kDecimalDelta, 8, make([&](size_t i) { return decimal(i, static_cast<double>(10000 + i) / 100.0); })},
        {Encoding::kIntegerFor, 8, make([&gen](size_t) { return 1000000 + gen() % 100000; })},
        {Encoding::kIntegerDelta, 8, make([](size_t i) { return 1000 + i * 3; })},
        // Run values kept as a decimal and as an integer sub-stream; and the four Huffman-coded encodings over skewed residuals.
        {Encoding::kRunLength, 8, make([](size_t i) { return Bits(static_cast<double>(i / 40) * 0.25); })},
        {Encoding::kRunLength, 4, make([](size_t i) { return 100 + i / 40; })},
        {Encoding::kIntegerForH, 8, make([&gen](size_t) { return 5000000 + static_cast<uint64_t>(-std::log((gen() >> 11) * (1.0 / 9007199254740992.0) + 1e-12) * 300); })},
        {Encoding::kIntegerDeltaH, 8, make([&gen](size_t i) { return 7000 + i * 9 + gen() % 6; })},
        {Encoding::kDecimalForH, 8, make([&](size_t i) { return decimal(i, static_cast<double>(static_cast<uint64_t>(-std::log((gen() >> 11) * (1.0 / 9007199254740992.0) + 1e-12) * 300)) / 10.0); })},
        {Encoding::kDecimalDeltaH, 8, make([&](size_t i) { return decimal(i, static_cast<double>(10000 + i * 5 + gen() % 9) / 100.0); })},
    };
    for (const Case &c : cases) {
        SCOPED_TRACE(testing::Message() << "encoding " << static_cast<int>(c.encoding) << ", width " << c.width);
        std::string data;
        ASSERT_TRUE(columns::EncodeStreamAs(c.encoding, c.values, c.width, data));
        const size_t stride = c.width + 3;
        std::vector<uint64_t> back(COUNT);
        std::vector<char> cells((COUNT - 1) * stride + c.width);
        for (size_t n = 0; n < data.size(); ++n) {
            const std::vector<char> cut(data.data(), data.data() + n);
            const std::string_view view(cut.data(), cut.size());
            EXPECT_FALSE(columns::DecodeStream(c.encoding, view, c.width, back)) << n << " bytes";
            EXPECT_FALSE(columns::DecodeCells(c.encoding, view, c.width, cells.data(), stride, COUNT)) << n << " bytes";
        }
        for (int trial = 0; trial < 4000; ++trial) {   // accepted or refused, but in bounds
            std::vector<char> flipped(data.begin(), data.end());
            for (uint64_t k = gen() % 4 + 1; k != 0; --k) {   // mostly in the stream's header
                const size_t span = gen() % 4 != 0 ? std::min<size_t>(flipped.size(), 12) : flipped.size();
                flipped[gen() % span] ^= static_cast<char>(1 + gen() % 255);
            }
            const std::string_view view(flipped.data(), flipped.size());
            static_cast<void>(columns::DecodeStream(c.encoding, view, c.width, back));
            static_cast<void>(columns::DecodeCells(c.encoding, view, c.width, cells.data(), stride, COUNT));
        }
    }
}

// 500 rows of 256 bytes holding 25 random two-decimal doubles each: the column method wins when it is offered.
std::string DecimalRows(const RowLayout &layout) {
    std::mt19937_64 gen(5);
    std::string raw(500 * 256, '\0');
    for (size_t i = 0; i < 500; ++i) {
        std::vector<XStore_Proto::FData> f;
        for (int c = 0; c < 25; ++c) f.push_back(xstore_test::FDouble(static_cast<double>(gen() % 10000) / 100.0));
        EXPECT_TRUE(layout.PackFromRowData(xstore_test::MakeRow(f), raw.data() + i * 256).Ok());
    }
    return raw;
}

TEST(FrozenColumnsTest, OnlySampleBlocksTryEveryMethod) {
    const RowLayout layout = MakeLayout({}, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    const std::string decimals = DecimalRows(layout);
    MethodChooser chooser;
    Options options;   // no layout yet: the first sample cannot choose the column method
    options.chooser = &chooser;
    std::string image;
    Method method{};
    ASSERT_TRUE(ChooseImage(decimals, 500, 1, options, image, method));
    const Method first = method;
    EXPECT_NE(first, Method::kColumns);
    EXPECT_EQ(chooser.current, first);
    options.columns = &columns;   // from here the column method would win, but only a sample asks it
    for (unsigned block = 1; block < XStoreTunables::FREEZE_SAMPLE_EVERY; ++block) {
        ASSERT_TRUE(ChooseImage(decimals, 500, 1, options, image, method));
        EXPECT_EQ(method, first) << "block " << block << " keeps the sample's method";
    }
    ASSERT_TRUE(ChooseImage(decimals, 500, 1, options, image, method));
    EXPECT_EQ(method, Method::kColumns) << "the next sample finds it";
    EXPECT_EQ(chooser.current, Method::kColumns);
    EXPECT_EQ(chooser.encoded, XStoreTunables::FREEZE_SAMPLE_EVERY + 1);
}

TEST(FrozenColumnsTest, WithoutAChooserEveryBlockIsASampleAndOnlyOfferedMethodsAreUsed) {
    const RowLayout layout = MakeLayout({}, 256);
    const ColumnLayout columns = ColumnsOf(layout);
    const std::string decimals = DecimalRows(layout);
    Options options;
    options.columns = &columns;
    std::string image;
    Method method{};
    ASSERT_TRUE(ChooseImage(decimals, 500, 1, options, image, method));
    EXPECT_EQ(method, Method::kColumns);
    options.methods = MethodBit(Method::kShuffle);
    ASSERT_TRUE(ChooseImage(decimals, 500, 1, options, image, method));
    EXPECT_EQ(method, Method::kShuffle);
    options.methods = MethodBit(Method::kColumns);
    options.columns = nullptr;
    EXPECT_FALSE(ChooseImage(decimals, 500, 1, options, image, method)) << "columns without a layout";
}

TEST(FrozenColumnsTest, TheMinimumSavingIsTwentyPercentUntilSet) {
    EXPECT_DOUBLE_EQ(DefaultMinRatio(), 1.25);
    SetMinSavingPercent(50);
    EXPECT_DOUBLE_EQ(DefaultMinRatio(), 2.0);
    EXPECT_DOUBLE_EQ(Options{}.min_ratio, 2.0);
    SetMinSavingPercent(XStoreTunables::FREEZE_MIN_SAVING_PERCENT);
    EXPECT_DOUBLE_EQ(DefaultMinRatio(), 1.25);
}

TEST(FrozenColumnHints, AHintedStreamDecodesToTheSameValuesAndKeepsTheEncoding) {
    std::vector<uint64_t> a(200), b(200);
    for (size_t i = 0; i < a.size(); ++i) { a[i] = 1000 + i * 3; b[i] = 900000 + i * 3; }
    columns::StreamHint hint;
    std::string full, hinted;
    const Encoding first = columns::EncodeStream(a, 8, full, &hint, true);
    const Encoding second = columns::EncodeStream(b, 8, hinted, &hint, false);
    EXPECT_EQ(second, first);
    std::vector<uint64_t> back(b.size());
    ASSERT_TRUE(columns::DecodeStream(second, hinted, 8, back));
    EXPECT_EQ(back, b);
}

TEST(FrozenColumnHints, ABlockOfLongRunsTakesRunLengthThoughTheHintStillFits) {
    std::vector<uint64_t> scattered(200), runs(200);
    std::mt19937_64 gen(7);
    for (uint64_t &v : scattered) v = gen() % (1u << 30);
    for (size_t i = 0; i < runs.size(); ++i) runs[i] = i % 50 == 0 ? gen() % (1u << 30) : runs[i - 1];
    columns::StreamHint hint;
    std::string out;
    const Encoding hinted = columns::EncodeStream(scattered, 8, out, &hint, true);
    ASSERT_NE(hinted, Encoding::kRunLength);
    ASSERT_EQ(columns::EncodeStream(runs, 8, out, &hint, false), Encoding::kRunLength);
    std::vector<uint64_t> back(runs.size());
    ASSERT_TRUE(columns::DecodeStream(Encoding::kRunLength, out, 8, back));
    EXPECT_EQ(back, runs);
    EXPECT_EQ(hint.encoding, static_cast<uint8_t>(hinted));   // the next block of the old shape needs no search
}

TEST(FrozenColumnHints, ValuesTheHintDoesNotSuitAreSearchedAgainAndEndNoLargerThanAFullSearch) {
    std::vector<uint64_t> steady(200), noisy(200);
    std::mt19937_64 gen(5);
    for (size_t i = 0; i < steady.size(); ++i) { steady[i] = i; noisy[i] = Bits(static_cast<double>(gen() % 1000000) / 100.0); }
    columns::StreamHint hint;
    std::string out, full;
    (void)columns::EncodeStream(steady, 8, out, &hint, true);
    const Encoding got = columns::EncodeStream(noisy, 8, out, &hint, false);
    const Encoding best = columns::EncodeStream(noisy, 8, full);
    EXPECT_EQ(got, best);
    EXPECT_EQ(out, full);
    EXPECT_EQ(hint.encoding, static_cast<uint8_t>(best));
}

}  // namespace
