// Wire compression measured against a real, already-running server (Stage 1 of
// docs/superpowers/specs/2026-11-22-wire-compression-design.md): one BatchInsert and
// one RangeQuery of the same rows with compression off and on, printing the bytes
// raw and on the wire, the ratio, the wall time and the client CPU per GB. A
// measurement, not a speed test; it asserts only that both modes give the same
// answers.
//
// Opt-in like XStoreClientLiveTest.cpp: skipped unless XSTORE_LIVE_ADDR and
// XSTORE_LIVE_PORT are set. XSTORE_WIRE_SHAPE picks the data: random, walk
// (default) or ticks, generated exactly as the codec bake-off generated them
// (.superpowers/sdd/2026-11-22-compression-sizing/wire/WireCapture.cpp, seed 7),
// so the ratios compare with its table. Run client and server on different
// machines, e.g.:
//   XSTORE_LIVE_ADDR=172.16.5.141 XSTORE_LIVE_PORT=9741 XSTORE_WIRE_SHAPE=ticks
//   ./xstore_client_tests --gtest_filter='ClientWireLiveTest.*'
#include <gtest/gtest.h>

#include <chrono>
#include <climits>
#include <cctype>
#include <cmath>
#include <cstdio>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "XStore_Client.h"

namespace {

using Rows = std::vector<std::pair<uint64_t, XStore_Proto::RowData>>;

constexpr size_t ROWS = 200'000;
constexpr size_t COLUMNS = 128;
constexpr short ROW_LENGTH = 1408;               // 128 doubles of 11 wire bytes each
constexpr uint64_t BASE_TIME = 1'262'304'000;    // 2010-01-01 00:00:00 UTC: 200,000 seconds stay in one year file

bool LiveServerEnv(std::string &addr, std::string &port) {
    const char *env_addr = std::getenv("XSTORE_LIVE_ADDR");
    const char *env_port = std::getenv("XSTORE_LIVE_PORT");
    if (env_addr && env_port && *env_addr && *env_port) {
        addr = env_addr;
        port = env_port;
        return true;
    }
    return false;
}

std::string UniqueDbName(const std::string &suffix) {
    char host[256] = {0};
    gethostname(host, sizeof(host) - 1);
    return "LIVE_" + suffix + "_" + std::string(host) + "_" + std::to_string(getpid());
}

// The bake-off's generator, draw for draw: one shared stream, a per-row draw for its (unused here) correlated base, and per column a price
// starting at 100 + column.
Rows MakeRows(std::string_view shape) {
    std::mt19937_64 rng{7};
    std::normal_distribution<double> nd{0, 1};
    std::uniform_real_distribution<double> u01{0, 1}, ur{-999999, 999999};
    std::vector<double> price(COLUMNS);
    for (size_t c = 0; c < COLUMNS; ++c) {
        price[c] = 100.0 + static_cast<double>(c);
        static_cast<void>(rng());   // the bake-off's per-column low-cardinality seed draw
    }
    Rows rows;
    rows.reserve(ROWS);
    for (size_t i = 0; i < ROWS; ++i) {
        static_cast<void>(nd(rng));
        XStore_Proto::RowData row;
        for (size_t c = 0; c < COLUMNS; ++c) {
            double x;
            if (shape == "random") {
                x = ur(rng);
            } else if (shape == "walk") {
                price[c] += 0.05 * nd(rng);
                x = price[c];
            } else {
                if (u01(rng) < 0.3) price[c] += (rng() & 1) ? 0.01 : -0.01;
                x = std::round(price[c] * 100.0) / 100.0;
            }
            row.add_fielddata()->set_doubledata(x);
        }
        rows.emplace_back(BASE_TIME + i, std::move(row));
    }
    return rows;
}

double CpuSeconds() {
    timespec ts{};
    clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
    return static_cast<double>(ts.tv_sec) + static_cast<double>(ts.tv_nsec) * 1e-9;
}

// MB and GB are 1e6 and 1e9 raw (uncompressed) bytes.
void PrintPhase(const std::string &shape, const char *mode, const char *phase, size_t rows, uint64_t frames, uint64_t raw, uint64_t wire,
                double wall_s, double cpu_s) {
    std::printf("WIRE shape=%s mode=%s phase=%s rows=%zu frames=%llu raw_MB=%.1f wire_MB=%.1f ratio=%.2f wall_s=%.3f client_cpu_s=%.3f "
                "client_cpu_s_per_GB=%.2f\n",
                shape.c_str(), mode, phase, rows, static_cast<unsigned long long>(frames), static_cast<double>(raw) / 1e6,
                static_cast<double>(wire) / 1e6, wire == 0 ? 0.0 : static_cast<double>(raw) / static_cast<double>(wire), wall_s, cpu_s,
                raw == 0 ? 0.0 : cpu_s / (static_cast<double>(raw) / 1e9));
    std::fflush(stdout);
}

// The status names the database (upper-cased by the server), which differs per mode.
std::string WithoutName(std::string status, std::string db_name) {
    for (char &ch : db_name) ch = static_cast<char>(std::toupper(static_cast<unsigned char>(ch)));
    for (size_t at; (at = status.find(db_name)) != std::string::npos;) status.replace(at, db_name.size(), "<db>");
    return status;
}

// An ASYNC insert is acknowledged before its rows are applied: a RangeQuery sent at once over this 284 MB batch returned every timestamp with an
// EMPTY row (Mystic, 2026-11-25), which would measure a 2 MB reply. Waits (outside the timed phases) until the first and last rows have their data.
bool WaitUntilApplied(XStoreClient &client, const std::string &db_name) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(120);
    while (std::chrono::steady_clock::now() < deadline) {
        bool applied = true;
        for (uint64_t ts : {BASE_TIME, BASE_TIME + ROWS - 1}) {
            auto reply = client.RangeQuery(ts, ts, db_name);
            applied = applied && reply->queryresponse_size() == 1 && static_cast<size_t>(reply->queryresponse(0).data().fielddata_size()) == COLUMNS;
        }
        if (applied) return true;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return false;
}

// Removes the test's database however the scope ends (a failed assertion, a timeout or bad_alloc thrown by the client), so a ~284 MB DB is
// never left on the shared server. Never throws from the destructor.
class DbRemover {
 public:
  DbRemover(XStoreClient &client, std::string db_name) : client_(client), db_name_(std::move(db_name)) {}
  DbRemover(const DbRemover &) = delete;
  DbRemover &operator=(const DbRemover &) = delete;
  ~DbRemover() {
      try {
          static_cast<void>(client_.RemoveDB(db_name_));
      } catch (const std::exception &e) {
          std::fprintf(stderr, "ClientWireLiveTest: RemoveDB(%s) failed: %s\n", db_name_.c_str(), e.what());
      } catch (...) {
          std::fprintf(stderr, "ClientWireLiveTest: RemoveDB(%s) failed\n", db_name_.c_str());
      }
  }

 private:
  XStoreClient &client_;
  std::string db_name_;
};

struct ModeResult {
    std::string insert_status;
    uint64_t reply_bytes = 0;
    int rows = 0;
    std::string first, last;
};

}  // namespace

TEST(ClientWireLiveTest, CompressionOffAndOnReportRatioAndCpu) {
    std::string addr, port;
    if (!LiveServerEnv(addr, port)) GTEST_SKIP() << "XSTORE_LIVE_ADDR/XSTORE_LIVE_PORT not set -- skipping the live wire-compression measurement";
    const char *env_shape = std::getenv("XSTORE_WIRE_SHAPE");
    const std::string shape = env_shape != nullptr && *env_shape != '\0' ? env_shape : "walk";
    ASSERT_TRUE(shape == "random" || shape == "walk" || shape == "ticks") << "XSTORE_WIRE_SHAPE must be random, walk or ticks, not " << shape;

    const Rows rows = MakeRows(shape);
    XStoreClient client(addr, port, /*timeoutMs=*/120000);
    ModeResult results[2];
    uint64_t off_reply_raw = 0;

    for (int m = 0; m < 2; ++m) {
        const bool on = m == 1;
        const char *label = on ? "on" : "off";
        const std::string db_name = UniqueDbName("WIRE_" + shape + "_" + label);
        client.SetCompression(on ? xstore_client::Compression::kOn : xstore_client::Compression::kOff);
        const std::string created = client.CreateDB(db_name, XStore_Proto::SECOND, ROW_LENGTH);
        const DbRemover remover(client, db_name);   // before the assertion: a DB created with a non-[INFO] status is removed too
        ASSERT_NE(created.find("[INFO]"), std::string::npos) << created;

        // Off sends nothing through the frame counters: the raw size is the request as encoded (the same bytes BatchInsert sends).
        const std::vector<uint32_t> sizes = xstore_client::MeasureRowSizes(rows, 0, rows.size(), xstore_client::TeamPolicy(1));
        const uint64_t request_bytes =
            xstore_client::EncodeBatchInsert(db_name, rows, 0, rows.size(), sizes, XStore_Proto::ASYNC, 120000, static_cast<size_t>(INT_MAX)).size();

        xstore_client::WireStats before = client.WireStatsSnapshot();
        auto wall0 = std::chrono::steady_clock::now();
        double cpu0 = CpuSeconds();
        const std::string inserted = client.BatchInsert(db_name, rows);
        double cpu_s = CpuSeconds() - cpu0;
        double wall_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - wall0).count();
        xstore_client::WireStats after = client.WireStatsSnapshot();
        EXPECT_NE(inserted.find("[INFO]"), std::string::npos) << inserted;
        results[m].insert_status = WithoutName(inserted, db_name);
        const uint64_t req_frames = after.requests_compressed - before.requests_compressed;
        PrintPhase(shape, label, "BatchInsert", rows.size(), req_frames, on ? after.request_raw_bytes - before.request_raw_bytes : request_bytes,
                   on ? after.request_wire_bytes - before.request_wire_bytes : request_bytes, wall_s, cpu_s);
        if (on) std::printf("WIRE shape=%s mode=on phase=BatchInsert compressed_share_of_request=%.3f\n", shape.c_str(),
                            static_cast<double>(after.request_raw_bytes - before.request_raw_bytes) / static_cast<double>(request_bytes));

        const auto wait0 = std::chrono::steady_clock::now();
        EXPECT_TRUE(WaitUntilApplied(client, db_name)) << "the inserted rows did not appear with their data within 120 s";
        std::printf("WIRE shape=%s mode=%s rows_applied_after_ack_s=%.3f\n", shape.c_str(), label,
                    std::chrono::duration<double>(std::chrono::steady_clock::now() - wait0).count());
        before = client.WireStatsSnapshot();
        wall0 = std::chrono::steady_clock::now();
        cpu0 = CpuSeconds();
        {
            auto reply = client.RangeQuery(BASE_TIME, BASE_TIME + ROWS - 1, db_name);
            cpu_s = CpuSeconds() - cpu0;
            wall_s = std::chrono::duration<double>(std::chrono::steady_clock::now() - wall0).count();
            after = client.WireStatsSnapshot();
            // The reply's raw size: its messages are the serialized reply cut into chunks, so the serialized size is their sum.
            const uint64_t reply_bytes = reply->ByteSizeLong();
            if (!on) off_reply_raw = reply_bytes;
            results[m].reply_bytes = reply_bytes;
            const uint64_t rep_frames = after.replies_compressed - before.replies_compressed;
            PrintPhase(shape, label, "RangeQuery", static_cast<size_t>(reply->queryresponse_size()), rep_frames,
                       on ? after.reply_raw_bytes - before.reply_raw_bytes : reply_bytes, on ? after.reply_wire_bytes - before.reply_wire_bytes : reply_bytes,
                       wall_s, cpu_s);
            // Chunks sent raw (server busier than its limit, or a chunk that did not shrink) are not in the frame counters, so `on` may
            // legitimately show fewer frames (or none): only printed. `off` never compresses.
            if (on) std::printf("WIRE shape=%s mode=on phase=RangeQuery compressed_share_of_reply=%.3f\n", shape.c_str(),
                                static_cast<double>(after.reply_raw_bytes - before.reply_raw_bytes) / static_cast<double>(off_reply_raw));
            if (!on) {
                EXPECT_EQ(rep_frames, 0u) << "replies compressed in mode off";
            }
            results[m].rows = reply->queryresponse_size();
            if (results[m].rows > 0) {
                results[m].first = reply->queryresponse(0).SerializeAsString();
                results[m].last = reply->queryresponse(results[m].rows - 1).SerializeAsString();
            }
        }
    }

    EXPECT_EQ(results[0].insert_status, results[1].insert_status);
    EXPECT_EQ(results[0].rows, static_cast<int>(ROWS));
    EXPECT_EQ(results[1].rows, results[0].rows);
    EXPECT_EQ(results[1].reply_bytes, results[0].reply_bytes);
    EXPECT_EQ(results[1].first, results[0].first);
    EXPECT_EQ(results[1].last, results[0].last);
}
