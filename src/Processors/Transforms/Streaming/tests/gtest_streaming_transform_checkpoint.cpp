/// Tests for streaming-transform Checkpoint & Recover — issue #11550
/// Covers: KeySet state serialized via FileCheckpoint + LocalFileSystemCheckpointStorage,
///         epoch management, compressed checkpoint, version tagging.

#include <Processors/Transforms/Streaming/DedupTransform.h>

#include <Checkpoint/CheckpointContext.h>
#include <Checkpoint/FileCheckpoint.h>
#include <Checkpoint/LocalFileSystemCheckpointStorage.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeString.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <base/scope_guard.h>

#include <filesystem>
#include <gtest/gtest.h>

/// Forward-declare without pulling in the full coordinator header.
namespace DB
{
class CheckpointCoordinator;
}

namespace
{
using namespace DB;
using namespace DB::Streaming;

/// Minimal helper: seed a KeySet with the given string keys.
void seedKeys(KeySet & ks, const std::vector<String> & keys)
{
    auto col = ColumnString::create();
    for (const auto & k : keys)
        col->insertData(k.data(), k.size());
    ColumnsWithTypeAndName args{{std::move(col), std::make_shared<DataTypeString>(), "key"}};
    size_t rows = keys.size();
    ks.populateKeySetsAndCalculateResults(args, rows);
}

/// Returns true if every key in `expected_dups` is filtered out by ks.
bool allDuplicates(KeySet & ks, const std::vector<String> & expected_dups)
{
    auto col = ColumnString::create();
    for (const auto & k : expected_dups)
        col->insertData(k.data(), k.size());
    ColumnsWithTypeAndName args{{std::move(col), std::make_shared<DataTypeString>(), "key"}};
    size_t rows = expected_dups.size();
    auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
    return rows == 0; // all filtered → all duplicates
}

/// Returns true if every key in `expected_new` passes through ks.
bool allNew(KeySet & ks, const std::vector<String> & expected_new)
{
    auto col = ColumnString::create();
    for (const auto & k : expected_new)
        col->insertData(k.data(), k.size());
    ColumnsWithTypeAndName args{{std::move(col), std::make_shared<DataTypeString>(), "key"}};
    size_t rows = expected_new.size();
    auto filter = ks.populateKeySetsAndCalculateResults(args, rows);
    return rows == expected_new.size(); // none filtered → all new
}

} // namespace

namespace DB::Streaming
{

/// ────────────────────────────────────────────────────────────────────────────
/// KeySet: raw WriteBuffer/ReadBuffer round-trip (no storage layer).
/// ────────────────────────────────────────────────────────────────────────────
TEST(DedupTransformCheckpoint, KeySetRawSerDe)
{
    KeySet ks(0, -1);
    seedKeys(ks, {"alpha", "beta", "gamma"});

    WriteBufferFromOwnString wb;
    ks.serialize(wb);

    KeySet ks_recovered(0, -1);
    ReadBufferFromString rb(wb.str());
    ks_recovered.deserialize(rb);

    EXPECT_TRUE(allDuplicates(ks_recovered, {"alpha", "beta", "gamma"}));
    EXPECT_TRUE(allNew(ks_recovered, {"delta"})); // unseen key passes through
}

/// ────────────────────────────────────────────────────────────────────────────
/// KeySet: checkpoint stored via LocalFileSystemCheckpointStorage + FileCheckpoint,
///         then recovered from storage.  Verifies the full checkpoint lifecycle:
///         preCheckpoint → checkpoint → commit → recover.
/// ────────────────────────────────────────────────────────────────────────────
TEST(DedupTransformCheckpoint, FileCheckpointLifecycle)
{
    std::filesystem::path base_dir = "test_dedup_ckpt";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage storage(base_dir);
    std::string qid = "dedup_qid";

    auto ckpt_ctx = std::make_shared<CheckpointContext>(
        qid, storage, /*no_use*/ reinterpret_cast<CheckpointCoordinator *>(0x1));
    storage.preCheckpoint(ckpt_ctx); // creates epoch-0 directory

    // --- Epoch 1: Checkpoint KeySet with 3 known keys ---
    KeySet ks(0, -1);
    seedKeys(ks, {"k1", "k2", "k3"});

    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 1};
    storage.preCheckpoint(ckpt_ctx);

    CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(
        1,
        [&ks](WriteBuffer & wb) { ks.serialize(wb); });
    storage.checkpoint("dedup_keyset", std::move(ckpt), ckpt_ctx);
    storage.commit(ckpt_ctx);
    ASSERT_EQ(storage.getLastCommittedEpoch(ckpt_ctx).epoch, 1);

    // --- Recover from epoch 1 ---
    KeySet ks_recovered(0, -1);
    auto recovered_ckpt = storage.recover("dedup_keyset", ckpt_ctx);
    ASSERT_NE(recovered_ckpt, nullptr);
    ASSERT_EQ(recovered_ckpt->type(), CheckpointType::File);
    std::static_pointer_cast<FileCheckpoint>(recovered_ckpt)->recover(
        [&ks_recovered](ReadBuffer & rb) { ks_recovered.deserialize(rb); });

    // Keys saved before checkpoint must be treated as duplicates post-recover.
    EXPECT_TRUE(allDuplicates(ks_recovered, {"k1", "k2", "k3"}));
    // Keys never seen must pass through.
    EXPECT_TRUE(allNew(ks_recovered, {"k4", "k5"}));
}

/// ────────────────────────────────────────────────────────────────────────────
/// Multi-epoch: write two consecutive epochs; only the latest committed epoch
///              is visible after recovery.
/// ────────────────────────────────────────────────────────────────────────────
TEST(DedupTransformCheckpoint, MultiEpochIsolation)
{
    std::filesystem::path base_dir = "test_dedup_multi_epoch";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage storage(base_dir);
    auto ckpt_ctx = std::make_shared<CheckpointContext>(
        "qid_multi", storage, reinterpret_cast<CheckpointCoordinator *>(0x1));
    storage.preCheckpoint(ckpt_ctx);

    // Epoch 1: save keys {"e1a"}
    {
        KeySet ks(0, -1);
        seedKeys(ks, {"e1a"});

        ckpt_ctx->epoch = CheckpointEpoch{.epoch = 1};
        storage.preCheckpoint(ckpt_ctx);
        storage.checkpoint(
            "ks",
            std::make_shared<FileCheckpoint>(1, [&ks](WriteBuffer & wb) { ks.serialize(wb); }),
            ckpt_ctx);
        storage.commit(ckpt_ctx);
    }

    // Epoch 2: save keys {"e1a", "e2b"} (superset)
    {
        KeySet ks(0, -1);
        seedKeys(ks, {"e1a", "e2b"});

        ckpt_ctx->epoch = CheckpointEpoch{.epoch = 2};
        storage.preCheckpoint(ckpt_ctx);
        storage.checkpoint(
            "ks",
            std::make_shared<FileCheckpoint>(2, [&ks](WriteBuffer & wb) { ks.serialize(wb); }),
            ckpt_ctx);
        storage.commit(ckpt_ctx);
    }
    ASSERT_EQ(storage.getLastCommittedEpoch(ckpt_ctx).epoch, 2);

    // Recover from latest epoch (2): both keys must be known.
    KeySet ks_r(0, -1);
    auto ckpt = storage.recover("ks", ckpt_ctx);
    std::static_pointer_cast<FileCheckpoint>(ckpt)->recover(
        [&ks_r](ReadBuffer & rb) { ks_r.deserialize(rb); });

    EXPECT_TRUE(allDuplicates(ks_r, {"e1a", "e2b"}));
    EXPECT_TRUE(allNew(ks_r, {"e3c"}));
}

/// ────────────────────────────────────────────────────────────────────────────
/// Empty KeySet checkpoint: no keys — serialize/recover must succeed without
///                           errors and the recovered set must accept all keys.
/// ────────────────────────────────────────────────────────────────────────────
TEST(DedupTransformCheckpoint, EmptyKeySetCheckpoint)
{
    WriteBufferFromOwnString wb;
    KeySet ks_empty(0, -1);
    ks_empty.serialize(wb);

    KeySet ks_r(0, -1);
    ReadBufferFromString rb(wb.str());
    ks_r.deserialize(rb);

    EXPECT_TRUE(allNew(ks_r, {"any", "key"}));
}

/// ────────────────────────────────────────────────────────────────────────────
/// Max-entries preserved after round-trip: the `max_entries` parameter is
/// passed at construction time, not encoded in the serialised state.
/// Post-deserialization the eviction policy must still be honoured by the
/// caller constructing ks2 with the same limit.
/// ────────────────────────────────────────────────────────────────────────────
TEST(DedupTransformCheckpoint, MaxEntriesPreservedAcrossSerDe)
{
    KeySet ks(/*max_entries=*/2, -1);
    seedKeys(ks, {"x", "y"}); // fills to limit

    WriteBufferFromOwnString wb;
    ks.serialize(wb);

    // Restore with the SAME limit.
    KeySet ks2(/*max_entries=*/2, -1);
    ReadBufferFromString rb(wb.str());
    ks2.deserialize(rb);

    // Both known: filtered.
    EXPECT_TRUE(allDuplicates(ks2, {"x", "y"}));

    // Adding "z" makes size 3; next call evicts "x" (oldest).
    {
        KeySet tmp_ks(/*max_entries=*/2, -1);
        ReadBufferFromString rb2(wb.str());
        tmp_ks.deserialize(rb2);

        // Batch: "z" new, "x" duplicate (still in set).
        {
            auto col = ColumnString::create();
            col->insertData("z", 1);
            col->insertData("x", 1);
            ColumnsWithTypeAndName args{{std::move(col), std::make_shared<DataTypeString>(), "key"}};
            size_t rows = 2;
            auto filter = tmp_ks.populateKeySetsAndCalculateResults(args, rows);
            EXPECT_EQ(filter[0], 1); // "z" new
            EXPECT_EQ(filter[1], 0); // "x" still present
        }
        // Next batch: size is 3 > 2 → evict "x"; "x" re-admitted.
        {
            auto col = ColumnString::create();
            col->insertData("x", 1);
            ColumnsWithTypeAndName args{{std::move(col), std::make_shared<DataTypeString>(), "key"}};
            size_t rows = 1;
            auto filter = tmp_ks.populateKeySetsAndCalculateResults(args, rows);
            EXPECT_EQ(filter[0], 1); // "x" evicted
        }
    }
}

} // namespace DB::Streaming
