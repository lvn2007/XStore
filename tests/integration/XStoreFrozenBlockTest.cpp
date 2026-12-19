// The frozen block image (include/XStore/XStore_FrozenBlock.h): round trip, refusal of data that does not compress, and detection of every kind of damage.
#include "include/XStore/XStore_FrozenBlock.h"

#include "include/XStore/XStore_Crc32c.h"

#include <gtest/gtest.h>

#include <cstddef>
#include <cstring>
#include <limits>
#include <random>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

namespace {
using namespace xstore::frozen;

std::string Rows(size_t bytes) {   // slots that look like rows: marker 1, then repeating small cells
    std::string s(bytes, '\0');
    for (size_t i = 0; i < bytes; ++i) s[i] = (i % 128 == 0) ? 1 : static_cast<char>((i / 8) % 5);
    return s;
}

std::string RandomBytes(size_t n, uint32_t seed) {
    std::mt19937 gen(seed);
    std::string s(n, '\0');
    for (char &c : s) c = static_cast<char>(gen());
    return s;
}

// What FreezeBlock does with one method: build the image and apply the size rule.
bool Freeze(const std::string &raw, uint32_t row_count, uint64_t sequence, double min_ratio, std::string &image, Method method = Method::kZstdRows) {
    return EncodeBlock(method, raw.data(), static_cast<uint32_t>(raw.size()), row_count, sequence, nullptr, image) &&
           ImageSavesEnough(image.size(), static_cast<uint32_t>(raw.size()), min_ratio);
}

// The CRC32C of the whole image with the crc field zeroed, in one pass: computed here, not by the code under test.
uint32_t ImageCrcOf(std::string image) {
    std::memset(image.data() + offsetof(BlockHeader, crc), 0, sizeof(uint32_t));
    return Crc32c(image.data(), image.size());
}

// `image` with one header field overwritten and the CRC recomputed, so that only the check on that field can refuse it.
template <typename Field>
std::string Forged(std::string image, size_t offset, Field value) {
    std::memcpy(image.data() + offset, &value, sizeof value);
    const uint32_t crc = ImageCrcOf(image);
    std::memcpy(image.data() + offsetof(BlockHeader, crc), &crc, sizeof crc);
    return image;
}

constexpr uint32_t DAMAGE_RAW_BYTES = 64 * 1024;
constexpr uint32_t DAMAGE_ROWS = 512;

std::string GoodImage() {
    const std::string raw = Rows(DAMAGE_RAW_BYTES);
    std::string image;
    EXPECT_TRUE(Freeze(raw, DAMAGE_ROWS, 3, 1.5, image));
    return image;
}

DecodeStatus Decode(const std::string &image, uint32_t expected = DAMAGE_RAW_BYTES) {
    std::vector<char> out(expected);
    return DecodeBlock(image.data(), image.size(), expected, DAMAGE_ROWS, out.data());
}

TEST(FrozenBlockTest, HeaderIs64BytesAndTheMagicIsNotARowMarker) {
    EXPECT_EQ(sizeof(BlockHeader), 64u);
    EXPECT_NE(BLOCK_MAGIC, 0x00);
    EXPECT_NE(BLOCK_MAGIC, 0x01);
}

// Version 1 images as written on 2026-12-15, kept as bytes: a later change that stops reading them strands every frozen file
// on disk. Raw: Rows(1024) as 16 slots, sequence 9. Decode only, so a newer zstd that writes other bytes cannot break it.
std::string FromHex(std::string_view hex) {
    std::string out;
    for (size_t i = 0; i + 1 < hex.size(); i += 2) out.push_back(static_cast<char>(std::stoi(std::string(hex.substr(i, 2)), nullptr, 16)));
    return out;
}

TEST(FrozenBlockTest, Version1ImagesStillDecode) {
    const std::string raw = Rows(1024);
    const std::pair<Method, std::string_view> golden[] = {
        {Method::kZstdRows,
    "fb01010040ca97ac090000000000000010000000000400004f0000000000000000000000000000000000000000000000"
    "0000000000000000000000000000000028b52ffd6000032d0200b2480b832221ffff166cc1166cc1166cc1166cc1166c"
    "065bb0055bc4166cc116b8055bb0055bb0055bb0055bb0059b017f9810f00700101c7e144854d10eedd082a42c4801"},
        {Method::kShuffle,
    "fb010200fdd1541d090000000000000010000000000400005f0000000000000000000000000000000000000000000000"
    "0000000000000000000000000000000028b52ffd600003ad0200b8010301040100010101020003010402030104020003"
    "01042120a01315ab0108b41422d020855122f0732620c34f40c672fc04642cc74f40c62ac7cf045cc6900c01062f185c"
    "6870c1e005035cf01b801adde12301"},
    };
    for (const auto &[method, hex] : golden) {
        const std::string image = FromHex(hex);
        EXPECT_TRUE(LooksFrozen(image.data())) << MethodName(method);
        EXPECT_EQ(static_cast<uint8_t>(image[0]), BLOCK_MAGIC);
        EXPECT_EQ(static_cast<uint8_t>(image[2]), static_cast<uint8_t>(method));
        std::string back(raw.size(), '\x7f');
        uint64_t sequence = 0;
        ASSERT_EQ(DecodeBlock(image.data(), image.size(), 1024, 16, back.data(), &sequence), DecodeStatus::kOk) << MethodName(method);
        EXPECT_EQ(back, raw) << MethodName(method);
        EXPECT_EQ(sequence, 9u);
    }
}

TEST(FrozenBlockTest, ABlockRoundTripsWithItsSequence) {
    const std::string raw = Rows(256 * 1024);
    std::string image;
    ASSERT_TRUE(Freeze(raw, 2048, 7, 1.5, image));
    EXPECT_TRUE(LooksFrozen(image.data()));
    EXPECT_LT(image.size() * 3, raw.size());
    std::string back(raw.size(), '\x7f');
    uint64_t sequence = 0;
    ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), 2048, back.data(), &sequence), DecodeStatus::kOk);
    EXPECT_EQ(back, raw);
    EXPECT_EQ(sequence, 7u);
}

TEST(FrozenBlockTest, DataThatDoesNotCompressEnoughIsNotFrozen) {
    const std::string raw = RandomBytes(256 * 1024, 5);
    std::string image;
    EXPECT_FALSE(Freeze(raw, 2048, 1, 1.5, image));
}

TEST(FrozenBlockTest, TheRatioThresholdIsHonoured) {
    const std::string raw = Rows(256 * 1024);
    std::string image;
    EXPECT_FALSE(Freeze(raw, 2048, 1, 1e6, image)) << "an impossible ratio freezes nothing";
}

TEST(FrozenBlockTest, ARawSlotIsNotFrozenAndANonImageIsReportedAsSuch) {
    const char raw_slot[8] = {1, 2, 3, 4, 5, 6, 7, 8};
    const char hole[8] = {0, 0, 0, 0, 0, 0, 0, 0};
    EXPECT_FALSE(LooksFrozen(raw_slot));
    EXPECT_FALSE(LooksFrozen(hole));
    std::vector<char> out(16);
    EXPECT_EQ(DecodeBlock(raw_slot, sizeof raw_slot, 16, 1, out.data()), DecodeStatus::kNotFrozen);
    EXPECT_EQ(DecodeBlock(hole, sizeof hole, 16, 1, out.data()), DecodeStatus::kNotFrozen);
}

TEST(FrozenBlockTest, EveryKindOfDamageIsDetected) {
    const std::string raw = Rows(64 * 1024);
    std::string image;
    ASSERT_TRUE(Freeze(raw, 512, 3, 1.5, image));
    std::string out(raw.size(), '\0');
    const auto decode = [&](const std::string &img, uint32_t expected) { return DecodeBlock(img.data(), img.size(), expected, DAMAGE_ROWS, out.data()); };

    EXPECT_EQ(decode(image, static_cast<uint32_t>(raw.size()) + 1), DecodeStatus::kCorrupt) << "a different raw length than the caller expects";
    EXPECT_EQ(decode(image, static_cast<uint32_t>(raw.size()) - 1), DecodeStatus::kCorrupt) << "a shorter raw length than the image holds";
    EXPECT_EQ(decode(image.substr(0, image.size() - 1), static_cast<uint32_t>(raw.size())), DecodeStatus::kCorrupt) << "truncated payload";
    EXPECT_EQ(decode(image.substr(0, 30), static_cast<uint32_t>(raw.size())), DecodeStatus::kCorrupt) << "truncated header";
    for (const size_t position : {size_t{1}, size_t{2}, size_t{5}, size_t{9}, size_t{17}, size_t{30}, size_t{64}, image.size() / 2, image.size() - 1}) {
        std::string damaged = image;
        damaged[position] = static_cast<char>(damaged[position] ^ 0x55);
        EXPECT_NE(decode(damaged, static_cast<uint32_t>(raw.size())), DecodeStatus::kOk) << "byte " << position;
    }
}

TEST(FrozenBlockTest, TheStoredCrcCoversHeaderAndPayload) {
    const std::string image = GoodImage();
    ASSERT_GT(image.size(), BLOCK_HEADER_BYTES);
    uint32_t stored = 0;
    std::memcpy(&stored, image.data() + offsetof(BlockHeader, crc), sizeof stored);
    EXPECT_EQ(stored, ImageCrcOf(image));
}

TEST(FrozenBlockTest, AForgedHeaderWithAValidCrcIsRefused) {
    const std::string image = GoodImage();
    ASSERT_EQ(Decode(Forged(image, offsetof(BlockHeader, sequence), uint64_t{9})), DecodeStatus::kOk) << "the resealing itself must be right";
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, version), uint8_t{2})), DecodeStatus::kCorrupt) << "version";
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, codec), uint8_t{9})), DecodeStatus::kCorrupt) << "codec";
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, flags), uint8_t{0x80})), DecodeStatus::kCorrupt) << "flags";
}

// 256 divides the block, so the shuffle decoder would take 512-byte slots and return kOk with permuted rows if nothing compared the count.
TEST(FrozenBlockTest, ARowCountThatDividesTheBlockButIsNotTheCallersIsRefused) {
    const std::string raw = Rows(DAMAGE_RAW_BYTES);
    std::string image;
    ASSERT_TRUE(Freeze(raw, DAMAGE_ROWS, 3, 1.25, image, Method::kShuffle));
    ASSERT_EQ(static_cast<uint8_t>(image[offsetof(BlockHeader, codec)]), 2);
    ASSERT_EQ(Decode(Forged(image, offsetof(BlockHeader, sequence), uint64_t{9})), DecodeStatus::kOk) << "the resealing itself must be right";
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, row_count), uint32_t{DAMAGE_ROWS / 2})), DecodeStatus::kCorrupt) << "shuffle, 512 -> 256";
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, row_count), uint32_t{2 * DAMAGE_ROWS})), DecodeStatus::kCorrupt) << "shuffle, 512 -> 1024";
    EXPECT_EQ(Decode(Forged(GoodImage(), offsetof(BlockHeader, row_count), uint32_t{256})), DecodeStatus::kCorrupt) << "zstd, 512 -> 256";
}

TEST(FrozenBlockTest, ARawLengthTheFrameDoesNotDeliverIsRefused) {
    constexpr uint32_t RAISED = DAMAGE_RAW_BYTES + 8;
    EXPECT_EQ(Decode(Forged(GoodImage(), offsetof(BlockHeader, raw_length), RAISED), RAISED), DecodeStatus::kCorrupt);
}

TEST(FrozenBlockTest, ACompressedLengthPastTheImageIsRefused) {
    std::string image = GoodImage();
    const uint32_t huge = 0xFFFFFFFFu;   // not resealed: the length has to be refused before any CRC reads that far
    std::memcpy(image.data() + offsetof(BlockHeader, compressed_length), &huge, sizeof huge);
    EXPECT_EQ(Decode(image), DecodeStatus::kCorrupt);
}

// The vectors are exactly as long as the truncated image, so that AddressSanitizer sees any read past it.
TEST(FrozenBlockTest, ATruncatedImageInAnExactBufferIsRefused) {
    const std::string image = GoodImage();
    std::vector<char> out(DAMAGE_RAW_BYTES);
    for (const size_t length : {image.size() - 1, BLOCK_HEADER_BYTES, size_t{30}}) {
        const std::vector<char> cut(image.data(), image.data() + length);
        EXPECT_EQ(DecodeBlock(cut.data(), cut.size(), DAMAGE_RAW_BYTES, DAMAGE_ROWS, out.data()), DecodeStatus::kCorrupt) << "length " << length;
    }
}

// The buffer is whole and intact, only the declared size is short: a missing size check decodes it successfully, so it shows without a sanitizer.
TEST(FrozenBlockTest, ADeclaredSizeShorterThanTheImageIsRefused) {
    const std::string image = GoodImage();
    std::vector<char> out(DAMAGE_RAW_BYTES);
    for (const size_t declared : {image.size() - 1, BLOCK_HEADER_BYTES - 1}) {
        EXPECT_EQ(DecodeBlock(image.data(), declared, DAMAGE_RAW_BYTES, DAMAGE_ROWS, out.data()), DecodeStatus::kCorrupt) << "declared " << declared;
    }
}

TEST(FrozenBlockTest, AnImageIsAlwaysSmallerThanItsBlockWhateverTheRatio) {
    const std::string noise = RandomBytes(4096, 11);
    std::string image;
    for (const double ratio : {0.5, 0.0, -1.0, std::numeric_limits<double>::quiet_NaN()}) {
        EXPECT_FALSE(Freeze(noise, 32, 1, ratio, image)) << "ratio " << ratio;
    }
    // A growing zero tail walks the image size across the raw length, the equal case included.
    int frozen = 0;
    for (size_t tail = 0; tail < 256; ++tail) {
        const std::string raw = noise + std::string(tail, '\0');
        if (!Freeze(raw, 32, 1, 0.0, image)) continue;
        ++frozen;
        EXPECT_LT(image.size(), raw.size()) << "tail " << tail;
    }
    EXPECT_GT(frozen, 0) << "the walk must reach images that are accepted";
}

TEST(FrozenBlockTest, ShuffleAndUnshuffleAreInverseAtEverySize) {
    for (const size_t rows : {size_t{1}, size_t{15}, size_t{16}, size_t{17}, size_t{33}, size_t{187}}) {
        for (const size_t length : {size_t{1}, size_t{15}, size_t{16}, size_t{17}, size_t{31}, size_t{48}, size_t{130}}) {
            const std::string noise = RandomBytes(rows * length, static_cast<uint32_t>(rows * 1000 + length));
            // Exact-size buffers, so that AddressSanitizer sees any access outside them.
            const std::vector<char> source(noise.begin(), noise.end());
            std::vector<char> planes(source.size()), back(source.size(), '\x7f');
            detail::ShuffleBytes(source.data(), rows, length, planes.data());
            for (size_t b = 0; b < length; ++b) ASSERT_EQ(planes[b * rows + rows - 1], source[(rows - 1) * length + b]);
            detail::UnshuffleBytes(planes.data(), rows, length, back.data());
            ASSERT_TRUE(back == source) << rows << " rows of " << length;
        }
    }
}

TEST(FrozenBlockTest, AShuffledBlockRoundTrips) {
    const std::string raw = Rows(256 * 1024);
    std::string image;
    ASSERT_TRUE(Freeze(raw, 2048, 5, 1.25, image, Method::kShuffle));
    EXPECT_EQ(static_cast<uint8_t>(image[offsetof(BlockHeader, codec)]), 2);
    std::string back(raw.size(), '\x7f');
    ASSERT_EQ(DecodeBlock(image.data(), image.size(), static_cast<uint32_t>(raw.size()), 2048, back.data()), DecodeStatus::kOk);
    EXPECT_EQ(back, raw);
}

TEST(FrozenBlockTest, ShuffleNeedsWholeRows) {
    const std::string raw = Rows(4096 + 1);
    std::string image;
    EXPECT_FALSE(EncodeBlock(Method::kShuffle, raw.data(), static_cast<uint32_t>(raw.size()), 32, 1, nullptr, image));
}

TEST(FrozenBlockTest, AShuffledImageWhoseRowCountDoesNotDivideTheBlockIsRefused) {
    const std::string raw = Rows(DAMAGE_RAW_BYTES);
    std::string image;
    ASSERT_TRUE(Freeze(raw, 512, 1, 1.25, image, Method::kShuffle));
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, row_count), uint32_t{513})), DecodeStatus::kCorrupt);
    EXPECT_EQ(Decode(Forged(image, offsetof(BlockHeader, row_count), uint32_t{0})), DecodeStatus::kCorrupt);
}

TEST(FrozenBlockTest, MethodNamesAndBits) {
    EXPECT_STREQ(MethodName(Method::kZstdRows), "zstd");
    EXPECT_STREQ(MethodName(Method::kShuffle), "shuffle");
    EXPECT_STREQ(MethodName(Method::kColumns), "columns");
    EXPECT_EQ(ALL_METHODS, 0b111);
}

}  // namespace
