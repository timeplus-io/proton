#include <Checkpoint/CheckpointContext.h>
#include <Checkpoint/CheckpointCoordinator.h>
#include <Checkpoint/FileCheckpoint.h>
#include <Checkpoint/LocalFileSystemCheckpointStorage.h>
#include <Compression/CompressedWriteBuffer.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>

#include <cstring>
#include <filesystem>
#include <system_error>

#include <gtest/gtest.h>

namespace DB
{
namespace ErrorCodes
{
extern const int CHECKPOINT_ALREADY_EXISTS;
}
}

using namespace DB;

TEST(FileCheckpoint, Basic)
{
    std::string base_dir = "test_file_ckpt";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage local_fs_ckpt_storage(base_dir);
    std::string qid = "qid_1";

    auto ckpt_ctx
        = std::make_shared<CheckpointContext>(qid, local_fs_ckpt_storage, /*no_use*/ reinterpret_cast<CheckpointCoordinator *>(0x1));
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx); /// Epoch 0 to create checkpoint dir

    /// Epoch 1
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 1};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(1, [](WriteBuffer & wb) { writeStringBinary("hello world!", wb); });
    local_fs_ckpt_storage.checkpoint("key1", std::move(ckpt), ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);
    ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, 1);

    ckpt = local_fs_ckpt_storage.recover("key1", ckpt_ctx);
    ASSERT_EQ(ckpt->getVersion(), 1);
    ASSERT_EQ(ckpt->type(), CheckpointType::File);
    std::static_pointer_cast<FileCheckpoint>(ckpt)->recover([](ReadBuffer & rb) {
        String data;
        readStringBinary(data, rb);
        ASSERT_EQ(data, String("hello world!"));
    });

    /// Epoch2 (No commit) (Compressed)
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 2};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    ckpt = std::make_shared<FileCheckpoint>(
        2,
        [](WriteBuffer & wb) {
            CompressedWriteBuffer compressed_wb(wb);
            writeStringBinary("happy!", compressed_wb);
            compressed_wb.finalize();
        },
        /*compressed=*/true);
    local_fs_ckpt_storage.checkpoint("key2", std::move(ckpt), ckpt_ctx);

    ckpt = local_fs_ckpt_storage.recover("key2", ckpt_ctx);
    ASSERT_EQ(ckpt->getVersion(), 2);
    ASSERT_EQ(ckpt->type(), CheckpointType::File);
    std::static_pointer_cast<FileCheckpoint>(ckpt)->recover([](ReadBuffer & rb) {
        String data;
        readStringBinary(data, rb);
        ASSERT_EQ(data, String("happy!"));
    });

    /// Epoch3
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 3};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);
    ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, 3);

    /// Remove all ckpt before epoch 3
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 3};
    local_fs_ckpt_storage.remove(ckpt_ctx);
    ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, 3);

    /// Epoch 1 was removed
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 1};
    ASSERT_FALSE(local_fs_ckpt_storage.checkpointDirExists(ckpt_ctx));

    /// Remove all
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 0};
    local_fs_ckpt_storage.remove(ckpt_ctx);
    ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, 0);
}

TEST(FileCheckpoint, Serder)
{
    std::string base_dir = "test_file_ckpt";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    /// Case-1: Serialize and deserialize
    {
        CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(1, [](WriteBuffer & wb) { writeStringBinary("hello world!", wb); });

        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/false);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/false);
        ASSERT_EQ(ckpt->getVersion(), 1);
        ASSERT_EQ(ckpt->type(), CheckpointType::File);
        std::static_pointer_cast<FileCheckpoint>(ckpt)->recover([](ReadBuffer & rb) {
            String data;
            readStringBinary(data, rb);
            ASSERT_EQ(data, String("hello world!"));
        });
    }

    /// Case-2: Serialize and deserialize with compressed
    {
        CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(2, [](WriteBuffer & wb) { writeStringBinary("happy!", wb); });

        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/true);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/true);
        ASSERT_EQ(ckpt->getVersion(), 2);
        ASSERT_EQ(ckpt->type(), CheckpointType::File);
        std::static_pointer_cast<FileCheckpoint>(ckpt)->recover([](ReadBuffer & rb) {
            String data;
            readStringBinary(data, rb);
            ASSERT_EQ(data, String("happy!"));
        });
    }

    /// Case-3: Serialize and deserialize with compressed (Variant)
    {
        CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(
            3,
            [](WriteBuffer & wb) {
                CompressedWriteBuffer compressed_wb(wb);
                writeStringBinary("happy!", compressed_wb);
                compressed_wb.finalize();
            },
            /*compressed=*/true);

        WriteBufferFromOwnString wb;
        ckpt->serialize(wb, /*compress_entity=*/true);
        ckpt = Checkpoint::deserialize(std::make_unique<ReadBufferFromString>(wb.str()), /*entity_compressed=*/true);
        ASSERT_EQ(ckpt->getVersion(), 3);
        ASSERT_EQ(ckpt->type(), CheckpointType::File);
        std::static_pointer_cast<FileCheckpoint>(ckpt)->recover([](ReadBuffer & rb) {
            String data;
            readStringBinary(data, rb);
            ASSERT_EQ(data, String("happy!"));
        });
    }
}

TEST(FileCheckpoint, CommitRetryIsIdempotent)
{
    std::string base_dir = "test_file_ckpt_commit_retry";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage local_fs_ckpt_storage(base_dir);
    auto ckpt_ctx
        = std::make_shared<CheckpointContext>("qid_commit_retry", local_fs_ckpt_storage, reinterpret_cast<CheckpointCoordinator *>(0x1));
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);

    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 1};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(1, [](WriteBuffer & wb) { writeStringBinary("state", wb); });
    local_fs_ckpt_storage.checkpoint("key1", std::move(ckpt), ckpt_ctx);

    /// Repeated commit of the same epoch must be supported (commit retry path).
    local_fs_ckpt_storage.commit(ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);
    ASSERT_EQ(local_fs_ckpt_storage.getLastCommittedEpoch(ckpt_ctx).epoch, 1);

    auto recovered = local_fs_ckpt_storage.recover("key1", ckpt_ctx);
    std::static_pointer_cast<FileCheckpoint>(recovered)->recover([](ReadBuffer & rb) {
        String data;
        readStringBinary(data, rb);
        ASSERT_EQ(data, String("state"));
    });
}

TEST(FileCheckpoint, PreCheckpointCleanup)
{
    std::string base_dir = "test_file_ckpt_precheckpoint_cleanup";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    LocalFileSystemCheckpointStorage local_fs_ckpt_storage(base_dir);
    auto ckpt_ctx = std::make_shared<CheckpointContext>(
        "qid_precheckpoint_cleanup", local_fs_ckpt_storage, reinterpret_cast<CheckpointCoordinator *>(0x1));

    /// Initialize epoch 0 checkpoint directory
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);

    /// Epoch 1: checkpoint and commit
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 1};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    CheckpointPtr ckpt = std::make_shared<FileCheckpoint>(1, [](WriteBuffer & wb) { writeStringBinary("e1", wb); });
    local_fs_ckpt_storage.checkpoint("key1", std::move(ckpt), ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);

    /// Re-precheckpointing an already committed epoch must report CHECKPOINT_ALREADY_EXISTS
    try
    {
        local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
        FAIL() << "Expected CHECKPOINT_ALREADY_EXISTS";
    }
    catch (const Exception & e)
    {
        ASSERT_EQ(e.code(), ErrorCodes::CHECKPOINT_ALREADY_EXISTS);
    }

    /// Epoch 2: written but not committed, then precheckpoint again should clear stale data
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 2};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    ckpt = std::make_shared<FileCheckpoint>(2, [](WriteBuffer & wb) { writeStringBinary("stale", wb); });
    local_fs_ckpt_storage.checkpoint("stale_key", std::move(ckpt), ckpt_ctx);
    ASSERT_TRUE(local_fs_ckpt_storage.exists("stale_key", ckpt_ctx).has_value());

    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    ASSERT_FALSE(local_fs_ckpt_storage.exists("stale_key", ckpt_ctx).has_value());

    /// Epoch 3: marked to delete, stale data should be cleared
    ckpt_ctx->epoch = CheckpointEpoch{.epoch = 3};
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    ckpt = std::make_shared<FileCheckpoint>(3, [](WriteBuffer & wb) { writeStringBinary("to_be_deleted", wb); });
    local_fs_ckpt_storage.checkpoint("deleted_key", std::move(ckpt), ckpt_ctx);
    local_fs_ckpt_storage.commit(ckpt_ctx);

    auto delete_mark_file = local_fs_ckpt_storage.getDisk(ckpt_ctx)->writeFile(ckpt_ctx->checkpointDir() / "delete");
    delete_mark_file->finalize();
    local_fs_ckpt_storage.preCheckpoint(ckpt_ctx);
    ASSERT_FALSE(local_fs_ckpt_storage.exists("deleted_key", ckpt_ctx).has_value());
}

TEST(CheckpointCoordinator, ShutdownFlushIdempotent)
{
    std::string base_dir = "test_checkpoint_coordinator_shutdown";
    std::filesystem::remove_all(base_dir);
    SCOPE_EXIT({ std::filesystem::remove_all(base_dir); });

    CheckpointConfig config;
    config.path = base_dir;
    config.teardown_flush_timeout_sec = 1;

    CheckpointCoordinator coordinator(config);
    coordinator.startup();

    /// No registered queries: flush should complete promptly without consuming the full timeout
    Stopwatch stopwatch;
    coordinator.triggerLastCheckpointAndFlush();
    ASSERT_LT(stopwatch.elapsedSeconds(), 1.0);

    /// Shutdown must be idempotent and release timer_service / pool resources
    coordinator.shutdown();
    coordinator.shutdown();
}
