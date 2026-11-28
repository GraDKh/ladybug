#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <string>
#include <vector>

#include "common/data_chunk/data_chunk_state.h"
#include "common/types/interval_t.h"
#include "common/types/types.h"
#include "common/vector/value_vector.h"
#include "graph_test/private_graph_test.h"
#include "gtest/gtest.h"
#include "main/connection.h"
#include "main/database.h"
#include "storage/buffer_manager/buffer_manager.h"
#include "storage/buffer_manager/memory_manager.h"
#include "storage/index/art_index.h"
#include <format>

using namespace lbug::common;
using namespace lbug::main;
using namespace lbug::storage;

namespace lbug {
namespace testing {

TEST(UniqueConstraintArtUnitTest, CompositeKeyEncodingAndArtOperations) {
    auto art = ArtPrimaryKeyIndex::createUniqueConstraintIndex("c_test", 1);
    EXPECT_TRUE(art->isEmpty());

    BufferManager bm(":memory:", "", 256 * 1024 * 1024 /*bufferPoolSize*/,
        512 * 1024 * 1024 /*maxDBSize*/, nullptr, true);
    MemoryManager mm(&bm, nullptr);

    auto state = std::make_shared<DataChunkState>();
    state->setToFlat();
    state->getSelVectorUnsafe().setToUnfiltered(1);

    ValueVector intVec(LogicalType::INT64(), &mm, state);
    ValueVector strVec(LogicalType::STRING(), &mm, state);
    ValueVector dblVec(LogicalType::DOUBLE(), &mm, state);

    // -0.0 and +0.0 encode identically for UNIQUE constraints.
    intVec.setValue<int64_t>(0, 42);
    strVec.setValue<std::string>(0, std::string("a\0b\1c", 5));
    dblVec.setValue<double>(0, -0.0);
    auto k1 = ArtKey::encodeCompositeSelected({&intVec, &strVec, &dblVec});
    ASSERT_TRUE(k1.has_value());

    dblVec.setValue<double>(0, 0.0);
    auto k2 = ArtKey::encodeCompositeSelected({&intVec, &strVec, &dblVec});
    ASSERT_TRUE(k2.has_value());
    EXPECT_EQ(*k1, *k2);

    // Embedded NULs vs boundary split never collide, and long (non-inlined) strings round-trip.
    strVec.setValue<std::string>(0, "a");
    auto k3 = ArtKey::encodeCompositeSelected({&intVec, &strVec, &dblVec});
    ASSERT_TRUE(k3.has_value());
    EXPECT_NE(*k1, *k3);

    strVec.setValue<std::string>(0, "long_non_inlined_string_key_value_0123456789");
    auto kLong = ArtKey::encodeCompositeSelected({&intVec, &strVec, &dblVec});
    ASSERT_TRUE(kLong.has_value());
    EXPECT_NE(*k1, *kLong);
    EXPECT_NE(*k3, *kLong);

    // NULL part yields nullopt.
    strVec.setNull(0, true);
    EXPECT_FALSE(ArtKey::encodeCompositeSelected({&intVec, &strVec, &dblVec}).has_value());
    strVec.setNull(0, false);

    // Equivalent intervals (1 month == 30 days) encode identically.
    ValueVector ivVec(LogicalType::INTERVAL(), &mm, state);
    ivVec.setValue<interval_t>(0, interval_t{1, 0, 0});
    auto iv1 = ArtKey::encodeCompositeSelected({&ivVec});
    ivVec.setValue<interval_t>(0, interval_t{0, 30, 0});
    auto iv2 = ArtKey::encodeCompositeSelected({&ivVec});
    ASSERT_TRUE(iv1.has_value() && iv2.has_value());
    EXPECT_EQ(*iv1, *iv2);

    // ART unique-key CRUD & stealTreeFrom.
    EXPECT_TRUE(art->insertUniqueKey(*k1));
    EXPECT_FALSE(art->insertUniqueKey(*k2));
    EXPECT_TRUE(art->containsKey(*k1));
    EXPECT_FALSE(art->containsKey(*k3));
    EXPECT_FALSE(art->isEmpty());
    EXPECT_TRUE(art->insertUniqueKey(*k3));

    std::vector<std::vector<uint8_t>> collected;
    art->forEachKey([&](const std::vector<uint8_t>& k) { collected.push_back(k); });
    EXPECT_EQ(collected.size(), 2u);

    auto target = ArtPrimaryKeyIndex::createUniqueConstraintIndex("c_target", 1);
    target->stealTreeFrom(*art);
    EXPECT_TRUE(art->isEmpty());
    EXPECT_TRUE(target->containsKey(*k1));
    EXPECT_TRUE(target->containsKey(*k3));
    EXPECT_TRUE(target->eraseUniqueKey(*k1));
    EXPECT_FALSE(target->eraseUniqueKey(*k1));
    EXPECT_FALSE(target->containsKey(*k1));
    EXPECT_TRUE(target->eraseUniqueKey(*k3));
    EXPECT_TRUE(target->isEmpty());
}

class UniqueConstraintArtDBTest : public EmptyDBTest {
protected:
    void SetUp() override {
        EmptyDBTest::SetUp();
        createDBAndConn();
    }
};

TEST_F(UniqueConstraintArtDBTest, CopyFromNodeAndMultiPairRelConstraints) {
    ASSERT_TRUE(
        conn->query("CREATE NODE TABLE A(id INT64 PRIMARY KEY, email STRING);")->isSuccess());
    ASSERT_TRUE(conn->query("CREATE NODE TABLE B(id INT64 PRIMARY KEY);")->isSuccess());
    ASSERT_TRUE(conn->query("CREATE NODE TABLE C(id INT64 PRIMARY KEY);")->isSuccess());
    ASSERT_TRUE(
        conn->query("CREATE REL TABLE R(FROM A TO B, FROM A TO C, tag STRING);")->isSuccess());
    ASSERT_TRUE(
        conn->query("CREATE CONSTRAINT a_email FOR (a:A) REQUIRE a.email IS UNIQUE;")->isSuccess());
    ASSERT_TRUE(conn->query("CREATE CONSTRAINT r_tag FOR ()-[r:R]-() REQUIRE r.tag IS UNIQUE;")
                    ->isSuccess());
    ASSERT_TRUE(
        conn->query("CREATE CONSTRAINT r_ep FOR ()-[r:R]-() REQUIRE (r.src, r.dst) IS UNIQUE;")
            ->isSuccess());

    const auto tmpDir = std::filesystem::path(databasePath).parent_path();
    const auto aGood = tmpDir / "a_good.csv";
    const auto aDup = tmpDir / "a_dup.csv";
    const auto bCsv = tmpDir / "b.csv";
    const auto cCsv = tmpDir / "c.csv";
    const auto rabGood = tmpDir / "rab_good.csv";
    const auto racDupTag = tmpDir / "rac_dup_tag.csv";
    const auto racGood = tmpDir / "rac_good.csv";
    {
        std::ofstream f(aGood);
        f << "id,email\n1,u1@x\n2,u2@x\n3,\n4,\n";
    }
    {
        std::ofstream f(aDup);
        f << "id,email\n5,u5@x\n6,u1@x\n";
    }
    {
        std::ofstream f(bCsv);
        f << "id\n10\n20\n";
    }
    {
        std::ofstream f(cCsv);
        f << "id\n100\n200\n";
    }
    {
        std::ofstream f(rabGood);
        f << "from,to,tag\n1,10,t1\n2,20,t2\n";
    }
    {
        std::ofstream f(racDupTag);
        f << "from,to,tag\n1,100,t1\n";
    }
    {
        std::ofstream f(racGood);
        f << "from,to,tag\n1,100,t3\n2,200,t4\n";
    }

    auto res = conn->query(std::format("COPY A FROM '{}';", aGood.string()));
    ASSERT_TRUE(res->isSuccess()) << res->toString();
    ASSERT_TRUE(conn->query(std::format("COPY B FROM '{}';", bCsv.string()))->isSuccess());
    ASSERT_TRUE(conn->query(std::format("COPY C FROM '{}';", cCsv.string()))->isSuccess());

    // Duplicate against pre-existing node row aborts entire COPY cleanly.
    res = conn->query(std::format("COPY A FROM '{}';", aDup.string()));
    ASSERT_FALSE(res->isSuccess());
    EXPECT_NE(res->getErrorMessage().find("Unique constraint a_email violated: duplicate key."),
        std::string::npos);
    // Row 5 was rolled back, so inserting email 'u5@x' now succeeds.
    res = conn->query("CREATE (:A {id: 5, email: 'u5@x'});");
    ASSERT_TRUE(res->isSuccess()) << res->toString();

    // Rel COPY into (A->B) succeeds.
    res = conn->query(std::format("COPY R FROM '{}' (from='A', to='B');", rabGood.string()));
    ASSERT_TRUE(res->isSuccess()) << res->toString();

    // Cross-pair duplicate COPY into (A->C) fails and rolls back cleanly.
    res = conn->query(std::format("COPY R FROM '{}' (from='A', to='C');", racDupTag.string()));
    ASSERT_FALSE(res->isSuccess());
    EXPECT_NE(res->getErrorMessage().find("Unique constraint r_tag violated: duplicate key."),
        std::string::npos);

    // Distinct COPY into (A->C) succeeds.
    res = conn->query(std::format("COPY R FROM '{}' (from='A', to='C');", racGood.string()));
    ASSERT_TRUE(res->isSuccess()) << res->toString();

    // Single-row duplicate endpoint insert fails immediately via ART.
    res = conn->query("MATCH (a:A {id: 1}), (c:C {id: 100}) CREATE (a)-[:R {tag: 't99'}]->(c);");
    ASSERT_FALSE(res->isSuccess());
    EXPECT_NE(res->getErrorMessage().find("Unique constraint r_ep violated: duplicate key."),
        std::string::npos);
}

TEST(UniqueConstraintConcurrencyTest, ConcurrentWritersCommitTimeRecheck) {
    SystemConfig cfg;
    cfg.enableMultiWrites = true;
    auto db = std::make_unique<Database>("", cfg);
    Connection c1(db.get());
    Connection c2(db.get());

    ASSERT_TRUE(c1.query("CREATE NODE TABLE N(id INT64 PRIMARY KEY, k INT64);")->isSuccess());
    ASSERT_TRUE(c1.query("CREATE REL TABLE E(FROM N TO N, tag STRING);")->isSuccess());
    ASSERT_TRUE(c1.query("CREATE CONSTRAINT nk FOR (n:N) REQUIRE n.k IS UNIQUE;")->isSuccess());
    ASSERT_TRUE(
        c1.query("CREATE CONSTRAINT etag FOR ()-[r:E]-() REQUIRE r.tag IS UNIQUE;")->isSuccess());
    ASSERT_TRUE(c1.query("CREATE (:N {id: 1, k: 1}), (:N {id: 2, k: 2});")->isSuccess());

    // Node table race: both transactions insert k=99 before either commits.
    ASSERT_TRUE(c1.query("BEGIN TRANSACTION;")->isSuccess());
    ASSERT_TRUE(c2.query("BEGIN TRANSACTION;")->isSuccess());
    ASSERT_TRUE(c1.query("CREATE (:N {id: 10, k: 99});")->isSuccess());
    ASSERT_TRUE(c2.query("CREATE (:N {id: 11, k: 99});")->isSuccess());
    auto commit1 = c1.query("COMMIT;");
    ASSERT_TRUE(commit1->isSuccess()) << commit1->toString();
    auto commit2 = c2.query("COMMIT;");
    ASSERT_FALSE(commit2->isSuccess());
    EXPECT_NE(commit2->getErrorMessage().find("Unique constraint nk violated: duplicate key."),
        std::string::npos);

    // Rel table race: both transactions insert tag='dup' before either commits.
    ASSERT_TRUE(c1.query("BEGIN TRANSACTION;")->isSuccess());
    ASSERT_TRUE(c2.query("BEGIN TRANSACTION;")->isSuccess());
    ASSERT_TRUE(c1.query("MATCH (a:N {id: 1}), (b:N {id: 2}) CREATE (a)-[:E {tag: 'dup'}]->(b);")
                    ->isSuccess());
    ASSERT_TRUE(c2.query("MATCH (a:N {id: 2}), (b:N {id: 1}) CREATE (a)-[:E {tag: 'dup'}]->(b);")
                    ->isSuccess());
    auto rCommit1 = c1.query("COMMIT;");
    ASSERT_TRUE(rCommit1->isSuccess()) << rCommit1->toString();
    auto rCommit2 = c2.query("COMMIT;");
    ASSERT_FALSE(rCommit2->isSuccess());
    EXPECT_NE(rCommit2->getErrorMessage().find("Unique constraint etag violated: duplicate key."),
        std::string::npos);
}

TEST(UniqueConstraintPerfTest, LargeScaleSingleCreateAndCreateConstraint) {
    if (std::getenv("LBUG_RUN_CONSTRAINT_PERF") == nullptr) {
        GTEST_SKIP() << "Set LBUG_RUN_CONSTRAINT_PERF=1 to run 1M-node/1K-rel performance test.";
    }
    const auto measure = [](bool withConstraint, double& createConstraintMs, double& relCreateMs) {
        SystemConfig cfg;
        auto db = std::make_unique<Database>("", cfg);
        Connection conn(db.get());
        ASSERT_TRUE(
            conn.query("CREATE NODE TABLE N(id INT64 PRIMARY KEY, val INT64);")->isSuccess());
        ASSERT_TRUE(conn.query("CREATE REL TABLE R(FROM N TO N, k INT64);")->isSuccess());

        const auto tmpCsv = std::filesystem::temp_directory_path() /
                            std::format("lbug_perf_nodes_{}.csv", withConstraint ? 1 : 0);
        {
            std::ofstream f(tmpCsv);
            f << "id,val\n";
            for (int64_t i = 0; i < 1000000; ++i) {
                f << i << "," << i << "\n";
            }
        }
        ASSERT_TRUE(conn.query(std::format("COPY N FROM '{}';", tmpCsv.string()))->isSuccess());
        std::filesystem::remove(tmpCsv);

        createConstraintMs = 0.0;
        if (withConstraint) {
            auto t0 = std::chrono::steady_clock::now();
            auto r1 = conn.query("CREATE CONSTRAINT n_val FOR (n:N) REQUIRE n.val IS UNIQUE;");
            ASSERT_TRUE(r1->isSuccess()) << r1->toString();
            auto r2 = conn.query(
                "CREATE CONSTRAINT r_ep FOR ()-[r:R]-() REQUIRE (r.src, r.k, r.dst) IS UNIQUE;");
            ASSERT_TRUE(r2->isSuccess()) << r2->toString();
            auto t1 = std::chrono::steady_clock::now();
            createConstraintMs = std::chrono::duration<double, std::milli>(t1 - t0).count();
        }

        auto tStart = std::chrono::steady_clock::now();
        for (int64_t i = 0; i < 1000; ++i) {
            auto r = conn.query(std::format(
                "MATCH (a:N {{id: {}}}), (b:N {{id: {}}}) CREATE (a)-[:R {{k: {}}}]->(b);", i,
                i + 1, i));
            ASSERT_TRUE(r->isSuccess()) << r->toString();
        }
        auto tEnd = std::chrono::steady_clock::now();
        relCreateMs = std::chrono::duration<double, std::milli>(tEnd - tStart).count();
        std::fprintf(stderr,
            "[PERF] withConstraint=%d: createConstraint(1M nodes)=%.1f ms, 1K rel CREATEs=%.1f "
            "ms\n",
            withConstraint ? 1 : 0, createConstraintMs, relCreateMs);
    };

    double unusedCreateMs = 0.0;
    double unconstrainedRelMs = 0.0;
    measure(false, unusedCreateMs, unconstrainedRelMs);
    double createConstraintMs = 0.0;
    double constrainedRelMs = 0.0;
    measure(true, createConstraintMs, constrainedRelMs);
    EXPECT_LT(constrainedRelMs, unconstrainedRelMs * 2.5);
    EXPECT_GT(createConstraintMs, 0.0);
}

} // namespace testing
} // namespace lbug
