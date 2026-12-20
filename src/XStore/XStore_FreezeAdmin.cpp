// The operator command of cold-block compression: freeze (or thaw) every freezable block of a database's year files, or of one year. A Stage 1
// stand-in for the Stage 2 freezer: it runs on the calling thread and compresses up to FREEZE_BATCH_BLOCKS blocks with no lock held, then holds their
// WRITE lock for one commit of about three flushes, so a big database is frozen in several calls with max_blocks. A year's .frz is removed by its
// first batch and written back once, when the call is done with the year.
#include <sys/stat.h>

#include <algorithm>
#include <array>
#include <filesystem>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

#include <spdlog/spdlog.h>

#include "include/XStore/XStore.h"
#include "include/XStore/XStore_Internal.h"
#include "include/XStore/XStore_FrozenColumns.h"
#include "include/XStore/XStore_FrozenFile.h"
#include "include/XStore/XStore_RowLayout.h"
#include "include/XStore/XStore_Tunables.h"

namespace {

uint64_t DiskBytesOf(const std::string &path) {
    struct stat st {};
    return stat(path.c_str(), &st) == 0 ? static_cast<uint64_t>(st.st_blocks) * 512 : 0;
}

// What compressed each database best, kept between calls (spec 2026-12-07). In memory only: after a restart the first block searches again. A record
// left by a removed database is harmless, it is matched by cell offset and width and dropped when its output comes out larger.
struct FreezeMemory {
    std::mutex mutex;
    std::unordered_map<std::string, xstore::frozen::MethodChooser> by_db;
};

FreezeMemory &Memory() {
    static FreezeMemory &memory = *new FreezeMemory();   // leaked, like the freeze registry: a freezer thread may outlive static destruction
    return memory;
}

}  // namespace

void xstore::frozen::ForgetFreezeChoicesForTests() {
    FreezeMemory &memory = Memory();
    std::lock_guard<std::mutex> lock(memory.mutex);
    memory.by_db.clear();
}

uint32_t xstore::frozen::BlocksRememberedForTests(const std::string &db_name) {
    FreezeMemory &memory = Memory();
    std::lock_guard<std::mutex> lock(memory.mutex);
    const auto it = memory.by_db.find(db_name);
    return it == memory.by_db.end() ? 0 : it->second.encoded;
}

XStore_Proto::Freeze_REP XStore::FreezeDatabase(std::string_view db_name_view, uint32_t year_filter, bool thaw, uint32_t max_blocks) {
    XStore_Proto::Freeze_REP rep;
    const std::string &db_name = UpperCaseInto(db_name_view);
    const std::string &db_base_path = CachedDbBasePath(db_name);
    const char *verb = thaw ? "Thawed" : "Froze";
    uint64_t changed = 0, skipped = 0, failed = 0;
    // Every return goes through here: the counts and byte totals so far are in the reply, whatever stopped the call.
    const auto reply = [&](const char *tag, const std::string &body) {
        rep.set_blockschanged(changed);
        rep.set_blocksskipped(skipped);
        rep.set_blocksfailed(failed);
        SetTaggedStatus(rep.mutable_status(), tag, fmt::format("[FREEZE] [DB: {}] - {}", db_name, body));
        return rep;
    };
    XStore_Proto::ConfigStruct cfg_struct;
    if (!GetOrLoadCfg(db_name, db_base_path, cfg_struct)) return reply("[WARNING] ", "DB does not exist");
    if (live_widen_pending_.load(std::memory_order_relaxed)) {
        return reply("[WARNING] ", "an index widening is pending; try again when it has finished");
    }
    const uint16_t row_length = static_cast<uint16_t>(cfg_struct.rowlength());
    std::string layout_error;
    const std::optional<xstore::layout::RowLayout> row_layout = xstore::layout::RowLayout::Make(
        xstore::layout::RowLayout::SchemaFromProto(cfg_struct.schema()), static_cast<size_t>(row_length), &layout_error);
    std::optional<xstore::frozen::ColumnLayout> columns;
    if (row_layout) {
        columns = xstore::frozen::ColumnsOf(*row_layout);
    } else {
        spdlog::warn("[FREEZE] [DB: {}] - No column method: {}", db_name, layout_error);
    }
    std::array<uint64_t, xstore::frozen::METHOD_COUNT> by_method{};
    std::vector<uint32_t> years;
    std::error_code ec;
    for (std::filesystem::directory_iterator it(db_base_path, ec), end; !ec && it != end; it.increment(ec)) {
        if (it->path().extension() != ".XSTORE") continue;
        const std::optional<unsigned short> year = xstore::frozen::YearOfStem(it->path().stem().string());
        if (year && (year_filter == 0 || *year == year_filter)) years.push_back(*year);
    }
    if (ec) return reply("[ERROR] ", fmt::format("Unable to list the DB's directory: {}", ec.message()));
    std::sort(years.begin(), years.end());
    xstore::frozen::MethodChooser chooser;   // a copy: two freezes of one database at once only overwrite each other's records
    {
        FreezeMemory &memory = Memory();
        std::lock_guard<std::mutex> lock(memory.mutex);
        chooser = memory.by_db[db_name];
    }
    std::string aborted;   // years left alone: being removed or replaced (retired map), failed, or of another row length (plan amendments F3, F4, F5)
    // A year takes part in the removal handshake while it is set up and during each batch (as an indexer pass does): a removal that covers it waits for
    // the batch in progress (so no freeze or thaw has its files pulled away, which would fail-stop it), and no further one starts.
    struct YearHold {
        explicit YearHold(const std::string &year_key) : key(year_key), held(EnterIndexerYear(year_key)) {}
        ~YearHold() {
            if (held) LeaveIndexerYear(key);
        }
        YearHold(const YearHold &) = delete;
        YearHold &operator=(const YearHold &) = delete;
        const std::string &key;
        const bool held;
    };
    const auto abort_note = [&aborted](uint32_t year) { aborted += fmt::format("{}{}", aborted.empty() ? "" : ", ", year); };
    std::vector<xstore::frozen::FreezeItem> batch;
    batch.reserve(XStoreTunables::FREEZE_BATCH_BLOCKS);
    for (const uint32_t year : years) {
        if (max_blocks != 0 && changed >= max_blocks) break;
        const std::string &path = CachedYearFilePath(db_base_path, static_cast<unsigned short>(year));
        const std::string year_key = fmt::format("{}/{}", db_base_path, year);   // the removal scopes' format
        std::shared_ptr<int> fd_handle;
        std::shared_ptr<xstore::frozen::FreezeMap> map;
        {
            // Under the hold: the file is not being removed, so GetOrOpenFile does not bring a removed one back, and the map is this file's own.
            const YearHold hold(year_key);
            XStore_Proto::ConfigStruct current;
            if (!hold.held || !GetOrLoadCfg(db_name, db_base_path, current) || current.rowlength() != cfg_struct.rowlength()) {
                abort_note(year);
                continue;
            }
            const uint64_t file_rows = xstore::frozen::FileRowCount(path, row_length);
            if (file_rows == 0) continue;
            fd_handle = GetOrOpenFile(path, row_length, file_rows - 1);
            if (!fd_handle) return reply("[ERROR] ", fmt::format("Unable to open {}.XSTORE; {} {} block(s) before it", year, verb, changed));
            rep.set_diskbytesbefore(rep.diskbytesbefore() + DiskBytesOf(path));
            map = xstore::frozen::FreezeRegistry::Instance().GetOrCreate(path, row_length, file_rows);
        }
        xstore::frozen::Options options;
        options.columns = columns ? &*columns : nullptr;
        options.chooser = &chooser;
        options.methods = xstore::frozen::OfferedMethods();
        bool abort_year = map->retired() || map->failed() || !xstore::frozen::LayoutMatches(*map, row_length);
        for (uint64_t block = 0; !abort_year && block < map->block_count() && (max_blocks == 0 || changed < max_blocks); ++block) {
            // A year file is sparse (a few MB of rows in a multi-GB file): skip the blocks that are wholly holes. A frozen block's image is data, so
            // the same skip finds the blocks a thaw has to visit.
            block = xstore::frozen::NextBlockWithData(*fd_handle, *map, block);
            if (block >= map->block_count()) break;
            const YearHold hold(year_key);
            if (!hold.held) {
                abort_year = true;
                break;
            }
            if (thaw) {
                if (!map->IsFrozen(block)) continue;
                if (xstore::frozen::ThawBlock(*fd_handle, *map, block)) {
                    ++changed;
                } else if (map->retired()) {
                    abort_year = true;
                } else {
                    ++failed;   // a damaged image, an I/O error, or a failed file (then the year stops too)
                    abort_year = map->failed();
                }
            } else {
                // The blocks with data among the next FREEZE_BATCH_BLOCKS numbers share one journal record; their commit locks that span only.
                const uint64_t room = max_blocks == 0 ? XStoreTunables::FREEZE_BATCH_BLOCKS
                                                      : std::min<uint64_t>(XStoreTunables::FREEZE_BATCH_BLOCKS, max_blocks - changed);
                const uint64_t end = std::min(map->block_count(), block + XStoreTunables::FREEZE_BATCH_BLOCKS);
                batch.clear();
                for (uint64_t next = block; next < end && batch.size() < room; next = xstore::frozen::NextBlockWithData(*fd_handle, *map, next + 1)) {
                    batch.push_back({.block = next});
                }
                xstore::frozen::FreezeBlocks(*fd_handle, *map, batch, options);
                for (const xstore::frozen::FreezeItem &item : batch) {
                    switch (item.result) {
                        case xstore::frozen::FreezeResult::kFrozen:
                            ++changed;
                            ++by_method[static_cast<size_t>(item.method) - 1];
                            break;
                        case xstore::frozen::FreezeResult::kAlreadyFrozen: break;
                        case xstore::frozen::FreezeResult::kRetired: abort_year = true; break;
                        case xstore::frozen::FreezeResult::kNotFreezable:
                        case xstore::frozen::FreezeResult::kNotCompressible: ++skipped; break;
                        case xstore::frozen::FreezeResult::kError:
                            ++failed;   // an I/O error (undone), a journal write failure, or a failed file (then the year stops too)
                            abort_year = abort_year || map->failed();
                            break;
                    }
                }
                block = batch.back().block;
            }
        }
        {
            const YearHold hold(year_key);
            if (hold.held) xstore::frozen::SaveAfterRun(*map);   // once per year and call, not once per block
        }
        if (abort_year || map->failed()) abort_note(year);
        rep.set_diskbytesafter(rep.diskbytesafter() + DiskBytesOf(path));
    }
    if (!thaw) {
        FreezeMemory &memory = Memory();
        std::lock_guard<std::mutex> lock(memory.mutex);
        memory.by_db[db_name] = std::move(chooser);
    }
    std::string methods;
    for (const xstore::frozen::Method method : xstore::frozen::METHODS) {
        const uint64_t blocks = by_method[static_cast<size_t>(method) - 1];
        if (blocks != 0) methods += fmt::format("{}{} {}", methods.empty() ? " (" : ", ", xstore::frozen::MethodName(method), blocks);
    }
    if (!methods.empty()) methods += ")";
    const std::string counts =
        fmt::format("{} {} block(s){}, {} skipped (not freezable or not compressible), {} failed", verb, changed, methods, skipped, failed);
    if (failed != 0) {
        return reply("[ERROR] ", fmt::format("{}; see the server log{}", counts,
                                             aborted.empty() ? "" : fmt::format("; year(s) {} not finished", aborted)));
    }
    if (!aborted.empty()) {
        return reply("[WARNING] ", fmt::format("{}; year(s) {} not finished: being removed, failed, or of another row length", counts, aborted));
    }
    return reply("[INFO] ", counts);
}
