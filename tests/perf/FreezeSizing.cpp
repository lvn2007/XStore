// What freezing saves for synthetic row-major data, per freeze-block size and zstd level, counting the filesystem's page rounding: each frozen block's
// image is written into a sparse file and the rest of its range is hole-punched, then st_blocks is read back. Run it on the machine whose filesystem
// will hold the data:   freeze_sizing <scratch dir> [row_length=1408]
// ideal_saved_pct is the saving without page rounding, so ideal_saved_pct - net_saved_pct is the rounding loss. The MB/s columns are single-threaded,
// zstd only (no CRC), with reused contexts as the freezer will use them, best of PASSES passes over the whole data set.
// The row bytes are an approximation of a typed fixed-layout slot (marker byte 1, then 8-byte cells), not the real layout: the point is the
// compressibility of row-major data shapes.
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <zstd.h>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <memory>
#include <random>
#include <string>
#include <vector>

namespace {

constexpr size_t ZONE_BYTES = 2u * 1024 * 1024;
constexpr size_t ZONES = 8;   // 16 MiB of rows per shape
constexpr size_t HEADER_BYTES = 64;
constexpr int PASSES = 3;

struct CCtxFree { void operator()(ZSTD_CCtx *ctx) const { ZSTD_freeCCtx(ctx); } };
struct DCtxFree { void operator()(ZSTD_DCtx *ctx) const { ZSTD_freeDCtx(ctx); } };

struct Block {
    size_t offset = 0;
    size_t length = 0;
    size_t payload = 0;   // compressed bytes
    bool frozen = false;
    std::vector<char> image;
};

[[noreturn]] void Fail(const char *what) {
    std::perror(what);
    std::exit(1);
}

std::vector<char> MakeRows(const std::string &shape, size_t row_length, size_t rows) {
    std::vector<char> data(rows * row_length, 0);
    std::mt19937_64 gen(42);
    std::normal_distribution<double> step(0.0, 0.5);
    std::vector<double> walk(row_length / 8, 100.0);
    const size_t cells = (row_length - 8) / 8;
    for (size_t r = 0; r < rows; ++r) {
        char *row = data.data() + r * row_length;
        row[0] = 1;
        for (size_t c = 0; c < cells; ++c) {
            double value = 0;
            if (shape == "random") value = std::uniform_real_distribution<double>(0, 1000)(gen);
            else if (shape == "walk") value = (walk[c] += step(gen));
            else if (shape == "ticks") value = std::round((100.0 + static_cast<double>(r / 50) * 0.01 + static_cast<double>(c)) * 100.0) / 100.0;
            else value = static_cast<double>(gen() % 8);   // "codes": low-cardinality categories
            std::memcpy(row + 8 + c * 8, &value, 8);
        }
    }
    return data;
}

double Seconds(std::chrono::steady_clock::time_point a, std::chrono::steady_clock::time_point b) { return std::chrono::duration<double>(b - a).count(); }

}  // namespace

int main(int argc, char **argv) {
    const size_t row_length = argc > 2 ? std::strtoul(argv[2], nullptr, 10) : 1408;
    if (argc < 2 || row_length < 16 || row_length > 65535) {
        std::fprintf(stderr, "usage: %s <scratch dir> [row_length 16..65535]\n", argv[0]);
        return 2;
    }
    const std::string path = std::string(argv[1]) + "/freeze_sizing.tmp";
    const size_t rows_per_zone = ZONE_BYTES / row_length;
    const size_t rows = rows_per_zone * ZONES;
    const std::unique_ptr<ZSTD_CCtx, CCtxFree> cctx(ZSTD_createCCtx());
    const std::unique_ptr<ZSTD_DCtx, DCtxFree> dctx(ZSTD_createDCtx());
    std::vector<char> back(ZONE_BYTES);
    std::vector<Block> blocks;
    std::printf("shape,parts,block_kib,level,ratio,frozen_fraction,net_saved_pct,compress_mb_s,decompress_mb_s,ideal_saved_pct\n");
    for (const char *shape : {"random", "walk", "ticks", "codes"}) {
        const std::vector<char> data = MakeRows(shape, row_length, rows);
        for (const size_t parts : {1u, 2u, 4u, 8u, 16u, 32u}) {
            const size_t rows_per_part = (rows_per_zone + parts - 1) / parts;
            blocks.clear();
            for (size_t zone = 0; zone < ZONES; ++zone) {
                for (size_t start = 0; start < rows_per_zone; start += rows_per_part) {
                    const size_t length = std::min(rows_per_part, rows_per_zone - start) * row_length;
                    blocks.push_back({(zone * rows_per_zone + start) * row_length, length, 0, false,
                                      std::vector<char>(HEADER_BYTES + ZSTD_compressBound(length))});
                }
            }
            for (const int level : {1, 3, 6, 9}) {
                double compress_s = std::numeric_limits<double>::infinity();
                for (int pass = 0; pass < PASSES; ++pass) {
                    double total = 0;
                    for (Block &block : blocks) {
                        const auto t0 = std::chrono::steady_clock::now();
                        block.payload = ZSTD_compressCCtx(cctx.get(), block.image.data() + HEADER_BYTES, block.image.size() - HEADER_BYTES,
                                                          data.data() + block.offset, block.length, level);
                        total += Seconds(t0, std::chrono::steady_clock::now());
                        if (ZSTD_isError(block.payload)) { std::fprintf(stderr, "compress: %s\n", ZSTD_getErrorName(block.payload)); return 1; }
                    }
                    compress_s = std::min(compress_s, total);
                }
                size_t frozen = 0, frozen_raw = 0, image_total = 0;
                for (Block &block : blocks) {
                    block.frozen = static_cast<double>(HEADER_BYTES + block.payload) * 1.5 <= static_cast<double>(block.length);
                    if (!block.frozen) continue;
                    ++frozen;
                    frozen_raw += block.length;
                    image_total += HEADER_BYTES + block.payload;
                }
                double decompress_s = std::numeric_limits<double>::infinity();
                for (int pass = 0; pass < PASSES && frozen != 0; ++pass) {
                    double total = 0;
                    for (const Block &block : blocks) {
                        if (!block.frozen) continue;
                        const auto t0 = std::chrono::steady_clock::now();
                        const size_t got = ZSTD_decompressDCtx(dctx.get(), back.data(), block.length, block.image.data() + HEADER_BYTES, block.payload);
                        total += Seconds(t0, std::chrono::steady_clock::now());
                        if (got != block.length || std::memcmp(back.data(), data.data() + block.offset, block.length) != 0) {
                            std::fprintf(stderr, "decompress: block at %zu does not round-trip\n", block.offset);
                            return 1;
                        }
                    }
                    decompress_s = std::min(decompress_s, total);
                }
                const int fd = open(path.c_str(), O_RDWR | O_CREAT | O_TRUNC, 0644);
                if (fd < 0 || ftruncate(fd, static_cast<off_t>(data.size())) != 0) Fail("create scratch file");
                for (const Block &block : blocks) {
                    const char *bytes = block.frozen ? block.image.data() : data.data() + block.offset;
                    const size_t size = block.frozen ? HEADER_BYTES + block.payload : block.length;
                    if (pwrite(fd, bytes, size, static_cast<off_t>(block.offset)) != static_cast<ssize_t>(size)) Fail("pwrite");
                    if (block.frozen && fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, static_cast<off_t>(block.offset + size),
                                                  static_cast<off_t>(block.length - size)) != 0) Fail("punch hole");
                }
                struct stat st {};
                if (fdatasync(fd) != 0 || fstat(fd, &st) != 0) Fail("fdatasync/fstat");
                close(fd);
                unlink(path.c_str());
                const double file_bytes = static_cast<double>(data.size());
                const double on_disk = static_cast<double>(st.st_blocks) * 512.0;
                std::printf("%s,%zu,%zu,%d,%.2f,%.2f,%.1f,%.0f,%.0f,%.1f\n", shape, parts, rows_per_part * row_length / 1024, level,
                            image_total != 0 ? static_cast<double>(frozen_raw) / static_cast<double>(image_total) : 0.0,
                            static_cast<double>(frozen) / static_cast<double>(blocks.size()),
                            100.0 * (1.0 - on_disk / file_bytes),
                            static_cast<double>(data.size()) / compress_s / 1e6,   // every block is compressed (and judged)
                            frozen != 0 ? static_cast<double>(frozen_raw) / decompress_s / 1e6 : 0.0,
                            100.0 * (1.0 - static_cast<double>(data.size() - frozen_raw + image_total) / file_bytes));
            }
        }
    }
    return 0;
}
