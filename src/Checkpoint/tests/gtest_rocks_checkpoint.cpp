#include <Checkpoint/CheckpointContext.h>
#include <Checkpoint/FileCheckpoint.h>
#include <Checkpoint/LocalFileSystemCheckpointStorage.h>
#include <Checkpoint/RocksCheckpoint.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>
#include <Common/Logger.h>
#include <Common/Rocks/RocksDB.h>

#include <cstring>
#include <filesystem>
#include <system_error>

#include <gtest/gtest.h>

namespace DB
{
class CheckpointCoordinator;
}

using namespace std::literals;
using namespace DB;

TEST(RocksCheckpoint, Basic)
{
    std::filesystem::path base_dir = "test_rocks_ckpt";
    std::filesystem::remove_all(base_dir);

    LocalFileSystemCheckpointStorage local_fs_ckpt_storage(base_dir / "ckpt_storage");

    rocksdb::Options options;
    options.create_if_missing = true;
    options.create_missing_column_families = true;
    auto rocks = RocksDB::createOrLoadIfExists(options, base_dir / "rocks", /*ttl_sec=*/0, /*cleanup_=*/false, getLogger("rocksut"));
    auto rocks_handler = rocks->getDefaultColumnFamilyHandler();
    auto rocks_handler2 = rocks->getOrCreateColumnFamilyHandler("another", /*ttl_sec=*/0);
    rocks_handler->put("k1"sv, "v1"sv);
    rocks_handler2->put("k2"sv, "v2"sv);

    auto ckpt_ctx
        = std::make_shared<CheckpointContext>("qid_1", local_fs_ckpt_storage, /*no_use*/ reinterpret_cast<CheckpointCoordinator *>(0x1));
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx); /// Epoch 0 to create checkpoint dir

    auto verify_case = [&](CheckpointPtr ckpt, Int64 epoch) {
        ckpt_ctx->epoch = CheckpointEpoch{.epoch = epoch};

        local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
        local_fs_ckpt_storage.checkpoint("key", std::move(ckpt), ckpt_ctx);
        local_fs_ckpt_storage.commit(ckpt_ctx);
        ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, epoch);

        auto recovered_rocks_path = base_dir / fmt::format("recovered_rocks{}", epoch);
        auto recovered_ckpt = local_fs_ckpt_storage.recover("key", ckpt_ctx);
        ASSERT_EQ(recovered_ckpt->type(), CheckpointType::Rocks);
        std::static_pointer_cast<RocksCheckpoint>(recovered_ckpt)->recover(recovered_rocks_path);
        rocks = RocksDB::createOrLoadIfExists(options, recovered_rocks_path, /*ttl=*/0, /*cleanup_=*/false, getLogger("rocksut"));
        rocks_handler = rocks->getDefaultColumnFamilyHandler();
        rocks_handler2 = rocks->getOrCreateColumnFamilyHandler("another", /*ttl_sec=*/0);

        std::string value;
        rocks_handler->get("k1"sv, value);
        ASSERT_EQ(value, "v1"sv);
        rocks_handler2->get("k2"sv, value);
        ASSERT_EQ(value, "v2"sv);
    };

    /// Case-1: Checkpoint/Recover rocks checkpoint directly (Epoch-1)
    {
        CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(1, rocks);
        verify_case(ckpt, 1);
    }

    /// Case-2: Checkpoint/Recover rocks checkpoint after serialized/deserialized (Epoch-2)
    {
        CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(2, rocks);
        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/false);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/false);
        ASSERT_EQ(ckpt->getVersion(), 2);
        verify_case(ckpt, 2);
    }

    /// Case-3: Checkpoint/Recover rocks checkpoint after serialized/deserialized with compressed (Epoch-2)
    {
        CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(3, rocks);
        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/true);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/true);
        ASSERT_EQ(ckpt->getVersion(), 3);
        verify_case(ckpt, 3);
    }
}

TEST(RocksCheckpoint, Incremental)
{
    std::filesystem::path base_dir = "test_rocks_ckpt";
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage local_fs_ckpt_storage(base_dir / "ckpt_storage");

    rocksdb::Options options;
    options.create_if_missing = true;
    options.create_missing_column_families = true;
    auto rocks = RocksDB::createOrLoadIfExists(options, base_dir / "rocks", /*ttl=*/0, /*cleanup_=*/true, getLogger("rocksut"));
    auto rocks_handler = rocks->getDefaultColumnFamilyHandler();
    auto rocks_handler2 = rocks->getOrCreateColumnFamilyHandler("another", /*ttl_sec=*/0);

    /// Updated k1 and added k2 in default handler
    rocks_handler->put("k1"sv, "vv1"sv);
    rocks_handler->put("k2"sv, "v2"sv);

    /// Added k1 and remove k2 in another handler
    rocks_handler2->put("k1"sv, "v1"sv);
    rocks_handler2->remove("k2"sv);

    auto ckpt_ctx
        = std::make_shared<CheckpointContext>("qid_1", local_fs_ckpt_storage, /*no_use*/ reinterpret_cast<CheckpointCoordinator *>(0x1));

    auto verify_case = [&](CheckpointPtr ckpt, Int64 epoch) {
        ckpt_ctx->epoch = CheckpointEpoch{.epoch = epoch};
        local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
        local_fs_ckpt_storage.checkpoint("key", std::move(ckpt), ckpt_ctx);
        local_fs_ckpt_storage.commit(ckpt_ctx);
        ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, epoch);

        auto recovered_rocks_path = base_dir / fmt::format("recovered_rocks{}", epoch);
        auto recovered_ckpt = local_fs_ckpt_storage.recover("key", ckpt_ctx);
        ASSERT_EQ(recovered_ckpt->type(), CheckpointType::Rocks);
        std::static_pointer_cast<RocksCheckpoint>(recovered_ckpt)->recover(recovered_rocks_path);
        rocks = RocksDB::createOrLoadIfExists(options, recovered_rocks_path, /*ttl=*/0, /*cleanup_=*/true, getLogger("rocksut"));
        rocks_handler = rocks->getDefaultColumnFamilyHandler();
        rocks_handler2 = rocks->getOrCreateColumnFamilyHandler("another", /*ttl_sec=*/0);

        std::string value;
        rocks_handler->get("k1"sv, value);
        ASSERT_EQ(value, "vv1"sv);
        rocks_handler->get("k2"sv, value);
        ASSERT_EQ(value, "v2"sv);
        rocks_handler2->get("k1"sv, value);
        ASSERT_EQ(value, "v1"sv);
        ASSERT_FALSE(rocks_handler2->tryGet("k2"sv, value));
    };

    /// Case-4: Checkpoint/Recover incremental rocks ckpt directly
    {
        CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(1, rocks);

        ckpt_ctx->epoch = CheckpointEpoch{.epoch = 3}; /// prev epoch before changing
        ASSERT_TRUE(ckpt->enableIncremental(local_fs_ckpt_storage.recover("key", ckpt_ctx)));
        verify_case(ckpt, 4);
    }

    /// Case-5: Checkpoint/Recover incremental rocks ckpt after serialized/deserialized
    {
        CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(1, rocks);

        ckpt_ctx->epoch = CheckpointEpoch{.epoch = 4}; /// prev epoch before changing
        auto prev_ckpt = local_fs_ckpt_storage.recover("key", ckpt_ctx);
        ASSERT_TRUE(ckpt->enableIncremental(prev_ckpt));

        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/false);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/false);
        ASSERT_TRUE(ckpt->enableIncremental(prev_ckpt));
        verify_case(ckpt, 5);
    }

    /// Case-6: Checkpoint/Recover incremental rocks ckpt after serialized/deserialized with compressed
    {
        CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(1, rocks);

        ckpt_ctx->epoch = CheckpointEpoch{.epoch = 5}; /// prev epoch before changing
        auto prev_ckpt = local_fs_ckpt_storage.recover("key", ckpt_ctx);
        ASSERT_TRUE(ckpt->enableIncremental(prev_ckpt));

        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/true);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/true);
        ASSERT_TRUE(ckpt->enableIncremental(prev_ckpt));
        verify_case(ckpt, 6);
    }
}

TEST(RocksCheckpoint, IncrementalFallbackToFull)
{
    std::filesystem::path base_dir = "test_rocks_ckpt_incremental_fallback";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage local_fs_ckpt_storage(base_dir / "ckpt_storage");
    rocksdb::Options options;
    options.create_if_missing = true;
    options.create_missing_column_families = true;
    auto rocks = RocksDB::createOrLoadIfExists(options, base_dir / "rocks", /*ttl_sec=*/0, /*cleanup_=*/false, getLogger("rocksut"));
    rocks->getDefaultColumnFamilyHandler()->put("k1"sv, "v1"sv);

    auto ckpt_ctx
        = std::make_shared<CheckpointContext>("qid_rocks_fallback", local_fs_ckpt_storage, reinterpret_cast<CheckpointCoordinator *>(0x1));
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);

    /// An incompatible previous checkpoint (a FileCheckpoint) must not enable incremental mode
    CheckpointPtr prev_ckpt = std::make_shared<FileCheckpoint>(1, [](WriteBuffer & wb) { writeStringBinary("not-rocks", wb); });
    CheckpointPtr ckpt = std::make_shared<RocksCheckpoint>(2, rocks);
    ASSERT_FALSE(ckpt->enableIncremental(prev_ckpt));
    ASSERT_FALSE(ckpt->isIncremental());

    /// The checkpoint must still materialize and recover as a full rocks checkpoint
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 2};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    local_fs_ckpt_storage.checkpoint("key", std::move(ckpt), ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);

    auto recovered_ckpt = local_fs_ckpt_storage.recover("key", ckpt_ctx);
    ASSERT_EQ(recovered_ckpt->type(), CheckpointType::Rocks);
    auto recovered_rocks_path = base_dir / "recovered_rocks";
    std::static_pointer_cast<RocksCheckpoint>(recovered_ckpt)->recover(recovered_rocks_path);
    rocks = RocksDB::createOrLoadIfExists(options, recovered_rocks_path, /*ttl=*/0, /*cleanup=*/false, getLogger("rocksut"));
    std::string value;
    ASSERT_TRUE(rocks->getDefaultColumnFamilyHandler()->tryGet("k1"sv, value));
    ASSERT_EQ(value, "v1"sv);
}
