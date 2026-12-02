// How long DecodeBlock takes on one 256 KiB freeze block, per method and data shape, on one core. A measurement tool, not a test
// (docs/superpowers/plans/2026-11-29-frozen-block-methods.md, Task 4). Run pinned: taskset -c 4 ./frozen_decode
// Exits 1 when a method that is the smallest for a shape takes more than the read budget there.
#include "include/XStore/XStore_FrozenBlock.h"
#include "include/XStore/XStore_FrozenColumns.h"
#include "include/XStore/XStore_RowLayout.h"

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <random>
#include <string>
#include <vector>

namespace {
using namespace xstore::frozen;
using xstore::layout::ColumnSpec;
using xstore::layout::Kind;
using xstore::layout::RowLayout;
using xstore::layout::Storage;

constexpr size_t BLOCKS = 64;
constexpr int PASSES = 5;
constexpr double BUDGET_US = 340.0;   // 1 ms point read less the raw read and the part of a frozen read that decoding does not explain

enum class Data { kGateCodes, kRandom, kFinance, kTicks };
struct Shape {
    const char *name;
    Data data;
    size_t row_length;
    size_t columns;
    bool typed;
};

uint64_t SplitMix64(uint64_t x) {
    x += 0x9E3779B97F4A7C15ULL;
    x = (x ^ (x >> 30)) * 0xBF58476D1CE4E5B9ULL;
    x = (x ^ (x >> 27)) * 0x94D049BB133111EBULL;
    return x ^ (x >> 31);
}

double Gauss(uint64_t row, uint64_t slot) {   // XBench DataManager::FinanceGauss, seed 1
    const uint64_t counter = 1 + row * 8 + slot * 2;
    const double u1 = static_cast<double>(SplitMix64(counter) >> 11) * 0x1p-53;
    const double u2 = static_cast<double>(SplitMix64(counter + 1) >> 11) * 0x1p-53;
    return std::sqrt(-2.0 * std::log1p(-u1)) * std::cos(6.28318530717958647692528676655900577 * u2);
}

[[noreturn]] void Die(const std::string &what) {
    std::fprintf(stderr, "frozen_decode: %s\n", what.c_str());
    std::exit(2);
}

std::string MakeRows(const Shape &shape, const RowLayout &layout, size_t rows) {
    std::string data(rows * shape.row_length, '\0');
    std::mt19937_64 gen(12345);
    std::uniform_real_distribution<double> unit(0.0, 1.0);
    std::vector<double> price(shape.columns);
    for (size_t c = 0; c < shape.columns; ++c) price[c] = 100.0 + static_cast<double>(c);
    double previous_close = 100.0;
    XStore_Proto::RowData row;
    for (size_t r = 0; r < rows; ++r) {
        row.clear_fielddata();
        double open = 0, high = 0, low = 0, close = 0;
        if (shape.data == Data::kFinance) {   // XBench DataManager::FillFinanceChunk
            const double change = Gauss(r, 0) * 2.0;
            close = r == 0 ? 100.0 : previous_close < 10.0 ? previous_close + std::fabs(change) : previous_close + change;
            open = r == 0 ? 100.0 : previous_close;
            previous_close = close;
            const double spread = std::fabs(Gauss(r, 1));
            high = std::max(open, close) + spread;
            low = std::min(open, close) - spread;
        }
        for (size_t c = 0; c < shape.columns; ++c) {
            XStore_Proto::FData *cell = row.add_fielddata();
            switch (shape.data) {
                case Data::kGateCodes: cell->set_doubledata(static_cast<double>(gen() % 8)); break;
                case Data::kRandom: {   // XBench DataManager::CellValue, seed 1
                    const double u = static_cast<double>(SplitMix64(1 + r * shape.columns + c) >> 11) * 0x1p-53;
                    cell->set_doubledata(-999999.0 + u * 1999998.0);
                    break;
                }
                case Data::kFinance:
                    if (c == 4) cell->set_int64data(static_cast<int64_t>(1000 + SplitMix64(1 + r * 8 + 4) % 999000ULL));
                    else cell->set_doubledata(c == 0 ? open : c == 1 ? high : c == 2 ? low : close);
                    break;
                case Data::kTicks:
                    if (unit(gen) < 0.3) price[c] += (gen() & 1) != 0 ? 0.01 : -0.01;
                    cell->set_doubledata(std::round(price[c] * 100.0) / 100.0);
                    break;
            }
        }
        const auto packed = layout.PackFromRowData(row, data.data() + r * shape.row_length);
        if (!packed.Ok()) Die(xstore::layout::DescribePackResult(packed));
    }
    return data;
}

double Microseconds(std::chrono::steady_clock::duration d) { return std::chrono::duration<double, std::micro>(d).count(); }

}  // namespace

int main() {
    const Shape shapes[] = {{"gate_codes typed", Data::kGateCodes, 1408, 172, true}, {"xbench_random dynamic", Data::kRandom, 1408, 128, false},
                            {"xbench_finance typed", Data::kFinance, 48, 5, true}, {"tick_prices typed", Data::kTicks, 1048, 128, true}};
    bool over = false;
    // Under a demand-driven governor the first measurement would run at a low clock: keep the core busy for a second first.
    for (const auto until = std::chrono::steady_clock::now() + std::chrono::seconds(1); std::chrono::steady_clock::now() < until;) {
    }
    for (const Shape &shape : shapes) {
        std::vector<ColumnSpec> schema;
        if (shape.typed) schema.assign(shape.columns, ColumnSpec{Kind::kDouble, Storage::kDefault, 0});
        if (shape.typed && shape.data == Data::kFinance) schema[4] = ColumnSpec{Kind::kInt64, Storage::kDefault, 0};
        std::string error;
        const auto layout = RowLayout::Make(schema, shape.row_length, &error);
        if (!layout) Die(error);
        const size_t zone_rows = std::max<size_t>(1, (2u << 20) / shape.row_length), block_rows = (zone_rows + 7) / 8;
        const size_t raw = block_rows * shape.row_length;
        const std::string data = MakeRows(shape, *layout, BLOCKS * block_rows);
        const ColumnLayout cells = ColumnsOf(*layout);

        struct Result { Method method; size_t bytes; double p50, p90; };
        std::vector<Result> results;
        for (const Method method : METHODS) {
            std::vector<std::string> images(BLOCKS);
            size_t bytes = 0;
            for (size_t b = 0; b < BLOCKS; ++b) {
                if (!EncodeBlock(method, data.data() + b * raw, static_cast<uint32_t>(raw), static_cast<uint32_t>(block_rows), 1, &cells, images[b])) {
                    Die(std::string(shape.name) + ": cannot encode with " + MethodName(method));
                }
                bytes += images[b].size();
            }
            std::string out(raw, '\0');
            std::vector<double> times;
            for (int pass = 0; pass <= PASSES; ++pass) {   // pass 0 warms up
                for (size_t b = 0; b < BLOCKS; ++b) {
                    const auto start = std::chrono::steady_clock::now();
                    const DecodeStatus status = DecodeBlock(images[b].data(), images[b].size(), static_cast<uint32_t>(raw), static_cast<uint32_t>(block_rows), out.data());
                    const auto stop = std::chrono::steady_clock::now();
                    if (status != DecodeStatus::kOk || std::memcmp(out.data(), data.data() + b * raw, raw) != 0) Die("wrong decode");
                    if (pass != 0) times.push_back(Microseconds(stop - start));
                }
            }
            std::sort(times.begin(), times.end());
            results.push_back({method, bytes, times[times.size() / 2], times[times.size() * 9 / 10]});
        }
        const auto smallest = std::min_element(results.begin(), results.end(), [](const Result &a, const Result &b) { return a.bytes < b.bytes; });
        for (const Result &r : results) {
            const bool winner = &r == &*smallest;
            const bool too_slow = winner && r.p50 > BUDGET_US;
            over = over || too_slow;
            std::printf("%-22s %-8s block %zu KiB saved %5.1f %% decode p50 %6.1f us p90 %6.1f us%s%s\n", shape.name, MethodName(r.method), raw / 1024,
                        100.0 * (1.0 - static_cast<double>(r.bytes) / static_cast<double>(BLOCKS * raw)), r.p50, r.p90, winner ? "  <- smallest" : "",
                        too_slow ? "  OVER BUDGET" : "");
        }
    }
    return over ? 1 : 0;
}
