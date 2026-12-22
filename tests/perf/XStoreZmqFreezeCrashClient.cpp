// Client of the freeze/thaw crash-replay run (tests/crashsim/freeze_run.py): loads versioned rows, then repeats
// freeze, SYNC rewrites of rows in frozen blocks (which thaws them), explicit thaw and rewrites of the thawed rows,
// logging every call; after a replayed crash state is restarted, `verify` checks every row.
//
//   xstore_zmq_freeze_client load   <host:port> <db> <rows> <log>        (the DB must exist: xstore_zmq_insert_client create)
//   xstore_zmq_freeze_client run    <host:port> <db> <seconds> <log>     (appends to the load's log)
//   xstore_zmq_freeze_client verify <host:port> <db> <log> [cut_epoch_ms]   (0 or absent: every ACK counts)
//
// Log lines: "# rows=<n>", "SENT <ms> <version> <row>...", "ACK <ms> <version>", "OP <freeze|write|thaw|quiet> <begin_ms> <end_ms> <changed>".
// A row at version v holds: column 0 = row index, column 1 = v, columns 2..63 a hash of (row, v, column) so that a
// frozen image spans several pages, the rest v*1000+column so that the block still compresses well past the minimum.
// verify requires of each row the newest version ACKed at or before the cut ("stale" below it, "missing" if absent),
// and of every row present a version that was sent for it, with all columns matching ("bad" otherwise).
// It then asks the server MIN, MAX and SUM of columns 0..2 over the whole year and 16 seeded sub-ranges, and FindByValue
// for sampled values of columns 0, 1 and 2, and compares each answer with the same computed from the rows just read
// ("sidecar" below): a stale zone map or bloom index left by a crash and trusted at the restart fails there, which a
// check of the rows alone cannot see. Every value is a whole number below 2^53, so the sums are exact.
#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <random>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include <zmq.hpp>

#include "XStore.pb.h"

namespace {

constexpr int COLUMNS = 128;                              // matches xstore_zmq_insert_client's row length
constexpr unsigned long long BASE_TS = 1704067200ULL;     // 2024-01-01: row i is row i of the year file
constexpr unsigned long long BLOCK_ROWS = 186;            // 256 KiB freeze block of 1408 B rows (only steers which rows are picked)
constexpr size_t LOAD_ROWS_PER_CALL = 500;

long long EpochMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

double Cell(unsigned long long row, unsigned long long version, int column) {
    if (column == 0) return static_cast<double>(row);
    if (column == 1) return static_cast<double>(version);
    if (column >= 64) return static_cast<double>(version * 1000 + static_cast<unsigned long long>(column));
    uint64_t x = (row * 1000003ULL + version) * 131ULL + static_cast<uint64_t>(column);
    x *= 0x9E3779B97F4A7C15ULL;
    return static_cast<double>(x >> 34);
}

class Server {
public:
    explicit Server(const std::string &address) : address_(address) {}

    // One request, one reply, on a fresh socket: a timed-out REQ socket cannot be reused.
    template <class Reply>
    [[nodiscard]] bool Call(const XStore_Proto::Request &request, Reply &reply) {
        zmq::socket_t socket(context_, zmq::socket_type::req);
        socket.set(zmq::sockopt::linger, 0);
        socket.set(zmq::sockopt::rcvtimeo, 120000);
        socket.connect("tcp://" + address_);
        const std::string payload = request.SerializeAsString();
        zmq::message_t message;
        if (!socket.send(zmq::buffer(payload), zmq::send_flags::none) || !socket.recv(message, zmq::recv_flags::none)) return false;
        return reply.ParseFromArray(message.data(), static_cast<int>(message.size()));
    }

private:
    std::string address_;
    zmq::context_t context_{1};
};

struct Session {
    Server server;
    std::string db;
    std::FILE *log;
    unsigned long long version = 0;

    // A SYNC BatchInsert of `rows` at the next version, logged before and (if acknowledged) after.
    [[nodiscard]] bool Write(const std::vector<unsigned long long> &rows) {
        ++version;
        XStore_Proto::Request request;
        XStore_Proto::BatchInsert_REQ *batch = request.mutable_batchinsert();
        batch->set_dbname(db);
        batch->set_durabilitymode(XStore_Proto::SYNC);
        std::fprintf(log, "SENT %lld %llu", EpochMs(), version);
        for (const unsigned long long row : rows) {
            std::fprintf(log, " %llu", row);
            XStore_Proto::BatchInsert_DATA *entry = batch->add_batchinsert_data();
            entry->set_timestamp(BASE_TS + row);
            for (int c = 0; c < COLUMNS; ++c) entry->mutable_data()->add_fielddata()->set_doubledata(Cell(row, version, c));
        }
        std::fprintf(log, "\n");
        std::fflush(log);
        XStore_Proto::BatchInsert_REP reply;
        if (!server.Call(request, reply) || reply.insertstatus().find("successfully") == std::string::npos) {
            std::cerr << "write failed: " << reply.insertstatus() << "\n";
            return false;
        }
        std::fprintf(log, "ACK %lld %llu\n", EpochMs(), version);
        std::fflush(log);
        return true;
    }

    // Freezes (or thaws) up to max_blocks blocks (0 = all); the number changed, or -1 on any failure.
    [[nodiscard]] long long Freeze(bool thaw, uint32_t max_blocks) {
        const long long begin = EpochMs();
        XStore_Proto::Request request;
        XStore_Proto::Freeze_REQ *freeze = request.mutable_freeze();
        freeze->set_dbname(db);
        freeze->set_thaw(thaw);
        freeze->set_maxblocks(max_blocks);
        XStore_Proto::Freeze_REP reply;
        if (!server.Call(request, reply) || reply.status().rfind("[INFO]", 0) != 0 || reply.blocksfailed() != 0) {
            std::cerr << "freeze/thaw failed: " << reply.status() << "\n";
            return -1;
        }
        Op(thaw ? "thaw" : "freeze", begin, static_cast<long long>(reply.blockschanged()));
        return static_cast<long long>(reply.blockschanged());
    }

    void Op(const char *name, long long begin, long long changed) {
        std::fprintf(log, "OP %s %lld %lld %lld\n", name, begin, EpochMs(), changed);
        std::fflush(log);
    }
};

std::vector<unsigned long long> PickRows(const std::vector<unsigned long long> &blocks, unsigned long long total, std::mt19937_64 &rng) {
    std::set<unsigned long long> rows;
    for (const unsigned long long block : blocks) {
        for (int k = 0; k < 3; ++k) rows.insert(std::min(total - 1, block * BLOCK_ROWS + rng() % BLOCK_ROWS));
    }
    return {rows.begin(), rows.end()};
}

int Load(Session &session, unsigned long long rows) {
    std::fprintf(session.log, "# rows=%llu\n", rows);
    for (unsigned long long first = 0; first < rows; first += LOAD_ROWS_PER_CALL) {
        std::vector<unsigned long long> batch;
        for (unsigned long long r = first; r < std::min(rows, first + LOAD_ROWS_PER_CALL); ++r) batch.push_back(r);
        if (!session.Write(batch)) return 1;
    }
    std::printf("LOAD rows=%llu calls=%llu\n", rows, session.version);
    return 0;
}

int Run(Session &session, unsigned long long rows, int seconds) {
    std::mt19937_64 rng(9497);
    const unsigned long long blocks = rows / BLOCK_ROWS;
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(seconds);
    long long frozen = 0, thawed = 0;
    int cycles = 0;
    // `passes` rewrites of rows of the same blocks under one "write" operation: a second pass lands in blocks the first one thawed, whose journal record
    // is still live (the checkpointer settles it later), the case a checkpoint that trims too early would lose.
    const auto write = [&](const std::vector<unsigned long long> &picked, int passes = 1) {
        const long long begin = EpochMs();
        size_t count = 0;
        for (int pass = 0; pass < passes; ++pass) {
            const std::vector<unsigned long long> batch = PickRows(picked, rows, rng);
            if (!session.Write(batch)) return false;
            count += batch.size();
        }
        session.Op("write", begin, static_cast<long long>(count));
        return true;
    };
    const auto quiet = [&](int ms) {
        const long long begin = EpochMs();
        std::this_thread::sleep_for(std::chrono::milliseconds(ms));
        session.Op("quiet", begin, 0);
    };
    while (std::chrono::steady_clock::now() < deadline) {
        const long long now_frozen = session.Freeze(false, 0);
        if (now_frozen <= 0) {
            std::cerr << "nothing froze in cycle " << cycles << ": the run would test nothing\n";
            return 1;
        }
        frozen += now_frozen;
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        std::set<unsigned long long> written;
        while (written.size() < 4) written.insert(rng() % blocks);
        if (!write({written.begin(), written.end()}, 2)) return 1;   // thaws four frozen blocks on the way, then writes into them again
        quiet(300);
        // An explicit thaw takes the lowest still-frozen blocks. One block on odd cycles: its journal record is then the last one.
        const uint32_t want = cycles % 2 == 0 ? 4 : 1;
        std::vector<unsigned long long> lowest;
        for (unsigned long long b = 0; lowest.size() < want && b < blocks; ++b) {
            if (written.count(b) == 0) lowest.push_back(b);
        }
        const long long now_thawed = session.Freeze(true, want);
        if (now_thawed != static_cast<long long>(want)) {
            std::cerr << "thawed " << now_thawed << " of " << want << "\n";
            return 1;
        }
        thawed += now_thawed;
        if (!write(lowest)) return 1;   // into the blocks just thawed
        quiet(cycles % 5 == 4 ? 6000 : 300);
        ++cycles;
    }
    std::printf("RUN cycles=%d frozen=%lld thawed_explicitly=%lld calls=%llu\n", cycles, frozen, thawed, session.version);
    return cycles > 0 ? 0 : 1;
}

struct Log {
    unsigned long long rows = 0;
    unsigned long long last_version = 0;
    std::vector<std::vector<unsigned long long>> sent;   // by version: the rows of that call
    std::vector<long long> acked_ms;                     // by version: 0 = never acknowledged
};

bool ReadLog(const std::string &path, Log &log) {
    std::ifstream in(path);
    std::string line;
    if (!std::getline(in, line) || line.rfind("# rows=", 0) != 0) return false;
    log.rows = std::strtoull(line.c_str() + 7, nullptr, 10);
    while (std::getline(in, line)) {
        std::istringstream words(line);
        std::string kind;
        long long ms = 0;
        unsigned long long version = 0, row = 0;
        words >> kind;
        if (kind != "SENT" && kind != "ACK") continue;
        words >> ms >> version;
        if (version >= log.sent.size()) {
            log.sent.resize(version + 1);
            log.acked_ms.resize(version + 1, 0);
        }
        if (kind == "SENT") {
            while (words >> row) log.sent[version].push_back(row);
            log.last_version = std::max(log.last_version, version);
        } else {
            log.acked_ms[version] = ms;
        }
    }
    return log.rows > 0;
}

constexpr int CHECKED_COLUMNS = 3;
using Cells = std::array<double, CHECKED_COLUMNS>;

// MIN/MAX/SUM and FindByValue against the rows read: the number of answers that differ (or were not answered).
unsigned long long CheckSidecars(Server &server, const std::string &db, const std::vector<Cells> &cells, const std::vector<char> &present,
                                 std::string &first_problem) {
    unsigned long long wrong = 0, checks = 0;
    const auto fail = [&](const std::string &what) {
        if (first_problem.empty()) first_problem = " first sidecar: " + what;
        ++wrong;
    };
    const unsigned long long rows = cells.size();
    std::mt19937_64 rng(4242);
    std::vector<std::pair<unsigned long long, unsigned long long>> ranges = {{0, rows - 1}};
    for (int k = 0; k < 16; ++k) {
        const unsigned long long a = rng() % rows;
        ranges.emplace_back(a, a + rng() % (rows - a));
    }
    for (const auto &[a, b] : ranges) {
        for (int column = 0; column < CHECKED_COLUMNS; ++column) {
            double lo = 0, hi = 0, sum = 0;
            bool any = false;
            for (unsigned long long i = a; i <= b; ++i) {
                if (!present[i]) continue;
                const double v = cells[i][column];
                lo = any ? std::min(lo, v) : v;
                hi = any ? std::max(hi, v) : v;
                sum += v;
                any = true;
            }
            if (!any) continue;
            const std::string where = " col " + std::to_string(column) + " rows " + std::to_string(a) + ".." + std::to_string(b);
            XStore_Proto::Request request;
            XStore_Proto::Min_REQ *min = request.mutable_min();
            min->set_dbname(db); min->set_starttime(BASE_TS + a); min->set_endtime(BASE_TS + b); min->set_columnidx(column);
            XStore_Proto::Min_REP min_reply;
            ++checks;
            if (!server.Call(request, min_reply) || min_reply.opresult().doubledata() != lo) {
                fail("MIN" + where + " server " + std::to_string(min_reply.opresult().doubledata()) + " scan " + std::to_string(lo) + " " + min_reply.opstatus());
            }
            XStore_Proto::Request max_request;
            XStore_Proto::Max_REQ *max = max_request.mutable_max();
            max->set_dbname(db); max->set_starttime(BASE_TS + a); max->set_endtime(BASE_TS + b); max->set_columnidx(column);
            XStore_Proto::Max_REP max_reply;
            ++checks;
            if (!server.Call(max_request, max_reply) || max_reply.opresult().doubledata() != hi) {
                fail("MAX" + where + " server " + std::to_string(max_reply.opresult().doubledata()) + " scan " + std::to_string(hi) + " " + max_reply.opstatus());
            }
            XStore_Proto::Request sum_request;
            XStore_Proto::Sum_REQ *total = sum_request.mutable_sum();
            total->set_dbname(db); total->set_starttime(BASE_TS + a); total->set_endtime(BASE_TS + b); total->set_columnidx(column);
            XStore_Proto::Sum_REP sum_reply;
            ++checks;
            if (!server.Call(sum_request, sum_reply) || sum_reply.opresult() != sum) {
                fail("SUM" + where + " server " + std::to_string(sum_reply.opresult()) + " scan " + std::to_string(sum) + " " + sum_reply.opstatus());
            }
        }
    }
    for (int k = 0; k < 24; ++k) {
        const int column = k % CHECKED_COLUMNS;
        unsigned long long row = rng() % rows;
        while (!present[row]) row = (row + 1) % rows;
        const double value = cells[row][column];
        unsigned long long expected = 0;
        for (unsigned long long i = 0; i < rows; ++i) expected += present[i] && cells[i][column] == value;
        XStore_Proto::Request request;
        XStore_Proto::FindByValue_REQ *find = request.mutable_findbyvalue();
        find->set_dbname(db); find->set_starttime(BASE_TS); find->set_endtime(BASE_TS + rows - 1); find->set_columnidx(column);
        find->mutable_value()->set_doubledata(value);
        XStore_Proto::FindByValue_REP reply;
        ++checks;
        if (!server.Call(request, reply) || static_cast<unsigned long long>(reply.queryresponse_size()) != expected) {
            fail("FindByValue col " + std::to_string(column) + " = " + std::to_string(value) + " server " + std::to_string(reply.queryresponse_size()) +
                 " scan " + std::to_string(expected));
        }
    }
    std::printf("SIDECAR checks=%llu wrong=%llu\n", checks, wrong);
    return wrong;
}

int Verify(Server &server, const std::string &db, const std::string &path, long long cut_ms) {
    Log log;
    if (!ReadLog(path, log)) {
        std::cerr << "bad log " << path << "\n";
        return 2;
    }
    std::vector<unsigned long long> required(log.rows, 0);
    std::vector<std::set<unsigned long long>> sent(log.rows);
    for (unsigned long long v = 1; v <= log.last_version; ++v) {
        const bool counts = log.acked_ms[v] != 0 && (cut_ms == 0 || log.acked_ms[v] <= cut_ms);
        for (const unsigned long long row : log.sent[v]) {
            sent[row].insert(v);
            if (counts) required[row] = std::max(required[row], v);
        }
    }
    unsigned long long missing = 0, stale = 0, bad = 0, unanswered = 0;
    std::vector<Cells> cells(log.rows);
    std::vector<char> present(log.rows, 0);
    std::string first_problem;
    const auto problem = [&](unsigned long long &count, unsigned long long row, const std::string &what) {
        if (first_problem.empty()) first_problem = " first: row " + std::to_string(row) + " " + what;
        ++count;
    };
    for (unsigned long long first = 0; first < log.rows; first += LOAD_ROWS_PER_CALL) {
        const unsigned long long end = std::min(log.rows, first + LOAD_ROWS_PER_CALL);
        XStore_Proto::Request request;
        XStore_Proto::RangeQuery_REQ *query = request.mutable_rangequery();
        query->set_dbname(db);
        query->set_starttime(BASE_TS + first);
        query->set_endtime(BASE_TS + end - 1);
        XStore_Proto::RangeQuery_REP reply;
        if (!server.Call(request, reply)) {
            unanswered += end - first;
            continue;
        }
        std::vector<const XStore_Proto::RowData *> found(end - first, nullptr);
        for (const XStore_Proto::UnaryQuery_REP &row : reply.queryresponse()) {
            const unsigned long long i = row.timestamp() - BASE_TS;
            if (i >= first && i < end && row.data().fielddata_size() > 0) found[i - first] = &row.data();
        }
        for (unsigned long long i = first; i < end; ++i) {
            const XStore_Proto::RowData *data = found[i - first];
            if (data == nullptr) {
                if (required[i] != 0) problem(missing, i, "absent, required version " + std::to_string(required[i]));
                continue;
            }
            if (data->fielddata_size() != COLUMNS) {
                problem(bad, i, "has " + std::to_string(data->fielddata_size()) + " columns");
                continue;
            }
            for (int c = 0; c < CHECKED_COLUMNS; ++c) cells[i][c] = data->fielddata(c).doubledata();
            present[i] = 1;
            const unsigned long long version = static_cast<unsigned long long>(data->fielddata(1).doubledata());
            bool matches = sent[i].count(version) != 0;
            for (int c = 0; matches && c < COLUMNS; ++c) matches = data->fielddata(c).doubledata() == Cell(i, version, c);
            if (!matches) {
                problem(bad, i, "holds values never written for it (version " + std::to_string(version) + ")");
            } else if (version < required[i]) {
                problem(stale, i, "has version " + std::to_string(version) + ", required " + std::to_string(required[i]));
            }
        }
    }
    const unsigned long long sidecar_wrong = unanswered == 0 ? CheckSidecars(server, db, cells, present, first_problem) : 0;
    std::printf("VERIFY rows=%llu missing=%llu stale=%llu bad=%llu unanswered=%llu sidecar_wrong=%llu%s\n", log.rows, missing, stale, bad, unanswered,
                sidecar_wrong, first_problem.c_str());
    return missing + stale + bad + unanswered + sidecar_wrong == 0 ? 0 : 1;
}

}  // namespace

int main(int argc, char **argv) {
    const std::string mode = argc > 1 ? argv[1] : "";
    if ((mode == "load" || mode == "run") && argc == 6) {
        std::FILE *log = std::fopen(argv[5], mode == "load" ? "w" : "a");
        if (log == nullptr) {
            std::cerr << "cannot open " << argv[5] << "\n";
            return 2;
        }
        Session session{Server(argv[2]), argv[3], log};
        int result = 2;
        if (mode == "load") {
            result = Load(session, std::strtoull(argv[4], nullptr, 10));
        } else {
            Log previous;
            if (ReadLog(argv[5], previous)) {
                session.version = previous.last_version;
                result = Run(session, previous.rows, std::atoi(argv[4]));
            } else {
                std::cerr << "run needs the log of a load\n";
            }
        }
        std::fclose(log);
        return result;
    }
    if (mode == "verify" && (argc == 5 || argc == 6)) {
        Server server(argv[2]);
        return Verify(server, argv[3], argv[4], argc == 6 ? std::atoll(argv[5]) : 0);
    }
    std::cerr << "usage: " << argv[0] << " load <host:port> <db> <rows> <log> | run <host:port> <db> <seconds> <log> | verify <host:port> <db> <log> [cut_ms]\n";
    return 2;
}
