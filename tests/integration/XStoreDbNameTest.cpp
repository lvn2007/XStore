// A client's database or file name must be one path component under the data store: "" would be the store itself, ".." the directory above it,
// "wal" the write-ahead log. Every removal below stays inside this test's scratch directory whatever it does with the name.
#include "XStoreTestSupport.h"

#include <gtest/gtest.h>

#include <cctype>
#include <filesystem>
#include <fstream>
#include <string>

namespace fs = std::filesystem;
using xstore_test::ScratchDir;

TEST(XStoreDbNameTest, OnlyOnePathComponentOtherThanTheWalDirectoryIsADbName) {
    for (const std::string &name : {std::string(), std::string("."), std::string(".."), std::string("A/B"), std::string("/A"), std::string("A/"),
                                    std::string("A\0B", 3), std::string("WAL")}) {
        EXPECT_FALSE(XStore::ValidDbName(name)) << name;
    }
    for (const char *name : {"A", "...", ".A", "A.B", "A..", "LIVE_X_HOST.DOMAIN_7", "WAL2", "A B"}) EXPECT_TRUE(XStore::ValidDbName(name)) << name;
    EXPECT_TRUE(XStore::ValidPathComponent("WAL"));
}

TEST(XStoreDbNameTest, ARemovalOrCreationOfANameThatIsNotADatabaseTouchesNothing) {
    for (auto &shard : XStore::cfg_shards) shard.map.clear();
    ScratchDir scratch("xstore_dbname");
    XStore store;
    ASSERT_NE(store.CreateDB("KEPTDB", XStore_Proto::SECOND, 128).createdbstatus().find("[INFO]"), std::string::npos);
    const fs::path store_dir = fs::current_path() / "DataStore";
    ASSERT_EQ(fs::path(store.data_store_dir), store_dir);
    std::ofstream(fs::current_path() / "sentinel") << "keep";
    // The log directory exists only if this process's WAL writers started in this store, so the test makes its own entry in it.
    fs::create_directories(store_dir / "WAL");
    std::ofstream(store_dir / "WAL" / "sentinel") << "keep";
    const auto expect_intact = [&] {
        EXPECT_TRUE(fs::exists(fs::current_path() / "sentinel"));
        EXPECT_TRUE(fs::exists(store_dir / "WAL" / "sentinel"));
        EXPECT_TRUE(fs::exists(store_dir / "KEPTDB" / "KEPTDB.CFG"));
    };
    expect_intact();
    for (const std::string &name : {std::string(), std::string("."), std::string(".."), std::string("./keptdb"), std::string("keptdb/"),
                                    std::string("KEPTDB\0X", 8), std::string("wal")}) {
        SCOPED_TRACE(name);
        std::string upper = name;
        for (char &c : upper) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
        ASSERT_FALSE(XStore::ValidDbName(upper)) << "not going to hand this name to a removal";
        EXPECT_NE(store.RemoveDB(name).removestatus().find("[WARNING]"), std::string::npos);
        expect_intact();
        XStore_Proto::RemoveDBFiles_REQ req;
        req.set_dbname(name);
        for (const char *file : {"KEPTDB.CFG", "sentinel", "WAL"}) req.add_filename(file);
        const XStore_Proto::RemoveDBFiles_REP refused = store.RemoveDBFiles(&req, name);
        EXPECT_EQ(refused.removestatus_size(), 3);
        for (const std::string &status : refused.removestatus()) EXPECT_NE(status.find("[WARNING]"), std::string::npos) << status;
        expect_intact();
        EXPECT_NE(store.CreateDB(name, XStore_Proto::SECOND, 128).createdbstatus().find("[WARNING]"), std::string::npos);
        expect_intact();
    }
    XStore_Proto::RemoveDBFiles_REQ req;
    req.set_dbname("KEPTDB");
    for (const std::string &file : {std::string(), std::string("."), std::string(".."), std::string("KEPTDB.CFG\0x", 12)}) req.add_filename(file);
    const XStore_Proto::RemoveDBFiles_REP rep = store.RemoveDBFiles(&req, "KEPTDB");
    ASSERT_EQ(rep.removestatus_size(), 4);
    for (const std::string &status : rep.removestatus()) EXPECT_NE(status.find("[WARNING]"), std::string::npos) << status;
    expect_intact();
}
