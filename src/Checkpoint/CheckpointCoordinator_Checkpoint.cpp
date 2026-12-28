#include <Checkpoint/CheckpointCoordinator.h>
#include <Checkpoint/FileCheckpoint.h>
#include <Checkpoint/LocalFileSystemCheckpointStorage.h>
#include <Checkpoint/LogStoreCheckpointContext.h>


#include <Cluster/Common/ExponentialBackoff.h>

#include <Common/Stopwatch.h>
#include <Common/assert_cast.h>
#include <Common/scope_guard_safe.h>

#include <base/sleep.h>

namespace DB
{

namespace ErrorCodes
{
extern const int RECOVER_CHECKPOINT_FAILED;
extern const int INGEST_TIMEOUT;
extern const int TIMEOUT_EXCEEDED;
extern const int SOCKET_TIMEOUT;
extern const int NETWORK_ERROR;
}

namespace
{
bool isForceFullCheckpointRequested(const CheckpointContextPtr & ckpt_ctx)
{
    if (auto logstore_ckpt_ctx = ckpt_ctx->tryGetExtra<LogStoreCheckpointContext>())
        return logstore_ckpt_ctx->force_request_full_ckpt.load(std::memory_order_relaxed);
    return false;
}

void requestFullCheckpoint(const CheckpointContextPtr & ckpt_ctx)
{
    if (auto logstore_ckpt_ctx = ckpt_ctx->tryGetExtra<LogStoreCheckpointContext>())
        logstore_ckpt_ctx->force_request_full_ckpt.store(true, std::memory_order_relaxed);
}

void clearFullCheckpointRequest(const CheckpointContextPtr & ckpt_ctx)
{
    if (auto logstore_ckpt_ctx = ckpt_ctx->tryGetExtra<LogStoreCheckpointContext>())
        logstore_ckpt_ctx->force_request_full_ckpt.store(false, std::memory_order_relaxed);
}

bool isRetriableCommitError(int error_code)
{
    return error_code == ErrorCodes::INGEST_TIMEOUT || error_code == ErrorCodes::TIMEOUT_EXCEEDED
        || error_code == ErrorCodes::SOCKET_TIMEOUT || error_code == ErrorCodes::NETWORK_ERROR;
}

/// Try to enable incremental checkpoint from the previous epoch. If the previous checkpoint is missing,
/// invalid or cannot be recovered, fall back to a full checkpoint instead of failing the checkpoint request.
bool tryEnableIncremental(
    const LoggerPtr & logger,
    const CheckpointStorage & storage,
    const CheckpointContextPtr & ckpt_ctx,
    const String & key,
    const CheckpointPtr & ckpt,
    std::optional<CheckpointPtr> prev_ckpt = std::nullopt)
{
    try
    {
        if (!prev_ckpt)
        {
            auto prev_ckpt_ctx = ckpt_ctx->cloneWithEpoch(ckpt_ctx->request_ctx->last_epoch);
            if (!storage.exists(key, prev_ckpt_ctx))
                return true;
            prev_ckpt = storage.recover(key, std::move(prev_ckpt_ctx));
        }

        if (!*prev_ckpt)
            return true;

        if (!ckpt->enableIncremental(std::move(*prev_ckpt)))
        {
            LOG_WARNING(
                logger,
                "Failed to enable incremental checkpoint for key={} query={} epoch={}, previous checkpoint is invalid, "
                "fallback to full checkpoint",
                key,
                ckpt_ctx->qid,
                ckpt_ctx->epoch);
            requestFullCheckpoint(ckpt_ctx);
            return false;
        }
        return true;
    }
    catch (...)
    {
        LOG_WARNING(
            logger,
            "Failed to recover previous checkpoint for key={} query={} epoch={}, fallback to full checkpoint: {}",
            key,
            ckpt_ctx->qid,
            ckpt_ctx->epoch,
            getCurrentExceptionMessage(true));
        requestFullCheckpoint(ckpt_ctx);
        return false;
    }
}
}

void CheckpointCoordinator::preCheckpoint(DB::CheckpointContextPtr ckpt_ctx)
{
    if (!ckpt_ctx->request_ctx)
    {
        ckpt_ctx->storage.preCheckpoint(ckpt_ctx);
        return;
    }

    const auto & settings = ckpt_ctx->request_ctx->settings;
    /// If the checkpoint is async, pre-checkpoint the storage locally first.
    if (settings->isAsync() && !ckpt_ctx->storage.isLocal())
    {
        /// Always checkpoints to local storage so that we can recover from local disk fastly
        local_ckpt_storage->preCheckpoint(ckpt_ctx);

        /// Metadata needs to be checkpointed to the target storage directly
        if (ckpt_ctx->epoch.empty())
            ckpt_ctx->storage.preCheckpoint(ckpt_ctx);
    }
    else
    {
        ckpt_ctx->storage.preCheckpoint(ckpt_ctx);
    }
}

void CheckpointCoordinator::checkpoint(
    VersionType version, const String & key, CheckpointContextPtr ckpt_ctx, std::function<void(WriteBuffer &)> do_ckpt)
{
    auto ckpt = std::make_shared<FileCheckpoint>(version, std::move(do_ckpt));
    checkpoint(key, std::move(ckpt), ckpt_ctx);
}

void CheckpointCoordinator::checkpoint(
    VersionType version, UInt32 node_id, CheckpointContextPtr ckpt_ctx, std::function<void(WriteBuffer &)> do_ckpt)
{
    auto ckpt = std::make_shared<FileCheckpoint>(version, std::move(do_ckpt));
    checkpoint(fmt::format("{}", node_id), std::move(ckpt), ckpt_ctx);

    checkpointed(version, node_id, std::move(ckpt_ctx));
}

void CheckpointCoordinator::checkpoint(UInt32 node_id, CheckpointPtr ckpt, CheckpointContextPtr ckpt_ctx)
{
    checkpoint(fmt::format("{}", node_id), ckpt, ckpt_ctx);

    checkpointed(ckpt->getVersion(), node_id, std::move(ckpt_ctx));
}

void CheckpointCoordinator::checkpoint(const String & key, CheckpointPtr ckpt, CheckpointContextPtr ckpt_ctx)
{
    if (!ckpt_ctx->request_ctx)
    {
        ckpt_ctx->storage.checkpoint(key, std::move(ckpt), ckpt_ctx);
        return;
    }

    const auto & settings = ckpt_ctx->request_ctx->settings;

    bool incremental = settings->isIncremental() && ckpt->supportsIncremental() && ckpt_ctx->epoch.epoch > 1;
    if (isForceFullCheckpointRequested(ckpt_ctx))
        incremental = false;

    /// If the checkpoint is async, we need to checkpoint to local storage first.
    if (settings->isAsync() && !ckpt_ctx->storage.isLocal())
    {
        if (incremental)
        {
            auto prev_ckpt_ctx = ckpt_ctx->cloneWithEpoch(ckpt_ctx->request_ctx->last_epoch);
            CheckpointPtr prev_ckpt;
            try
            {
                if (local_ckpt_storage->exists(key, prev_ckpt_ctx))
                    prev_ckpt = local_ckpt_storage->recover(key, prev_ckpt_ctx);
                else if (ckpt_ctx->storage.exists(key, prev_ckpt_ctx))
                    prev_ckpt = ckpt_ctx->storage.recover(key, prev_ckpt_ctx);
            }
            catch (...)
            {
                LOG_WARNING(
                    logger,
                    "Failed to recover previous local checkpoint for key={} query={} epoch={}, fallback to full checkpoint: {}",
                    key,
                    ckpt_ctx->qid,
                    ckpt_ctx->epoch,
                    getCurrentExceptionMessage(true));
                requestFullCheckpoint(ckpt_ctx);
                prev_ckpt.reset();
            }

            if (prev_ckpt)
                tryEnableIncremental(logger, *local_ckpt_storage, ckpt_ctx, key, ckpt, std::move(prev_ckpt));
        }

        /// Always checkpoints to local storage so that we can recover from local disk fastly
        local_ckpt_storage->checkpoint(key, std::move(ckpt), ckpt_ctx);

        /// Metadata needs to be checkpointed to the target storage directly
        if (ckpt_ctx->epoch.empty())
        {
            auto local_ckpt = local_ckpt_storage->recover(key, ckpt_ctx);
            ckpt_ctx->storage.checkpoint(key, std::move(local_ckpt), ckpt_ctx);
        }
    }
    else
    {
        if (incremental)
            tryEnableIncremental(logger, ckpt_ctx->storage, ckpt_ctx, key, ckpt);

        ckpt_ctx->storage.checkpoint(key, std::move(ckpt), ckpt_ctx);
    }
}

void CheckpointCoordinator::checkpointed(VersionType /*version*/, UInt32 node_id, CheckpointContextPtr ckpt_ctx)
{
    if (node_id == std::numeric_limits<UInt32>::max())
        return; /// Skip non-logical nodes

    bool ckpt_epoch_done = false;
    {
        std::scoped_lock lock(mutex);
        auto iter = queries.find(ckpt_ctx->qid);
        if (iter == queries.end())
            /// Unregistered
            return;

        if (ckpt_ctx->epoch != iter->second->current_epoch)
        {
            if (!iter->second->ack_nodes_readonly.contains(node_id))
            {
                LOG_WARNING(
                    logger,
                    "Ignored checkpoint ack from non-ack node: node_id={} ack_epoch={} current_epoch={} query_id={} ack_nodes_count={}",
                    node_id,
                    ckpt_ctx->epoch,
                    iter->second->current_epoch,
                    ckpt_ctx->qid,
                    iter->second->ack_nodes.size());
                return;
            }

            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Checkpoint ack epoch mismatch: node_id={} ack_epoch={} current_epoch={} query_id={} ack_nodes_count={}",
                node_id,
                ckpt_ctx->epoch,
                iter->second->current_epoch,
                ckpt_ctx->qid,
                iter->second->ack_nodes.size());
        }

        chassert(ckpt_ctx->request_ctx);

        if (iter->second->ack(node_id))
        {
            /// All ack nodes in the DAG have acked
            /// 1) Commit `committed` flag file to query ckpt directory for that epoch
            ckpt_epoch_done = commit(ckpt_ctx);

            /// 2) Update committed epoch metrics
            ckpt_ctx->request_ctx->metrics->stopwatch.stop();
            iter->second->metrics = ckpt_ctx->request_ctx->metrics;
        }
    }

    if (ckpt_epoch_done)
        ckpt_ctx->request_ctx->onFinish(ckpt_ctx);
}

bool CheckpointCoordinator::commit(CheckpointContextPtr ckpt_ctx)
{
    /// Direct commit to local storage. If committing encounters a transient timeout or network error,
    /// retry since repeated commit is supported (idempotent).
    chassert(ckpt_ctx->request_ctx);

    cluster::ExponentialBackoff backoff_ms(
        /*initial_interval_=*/1'000,
        /*multiplier_=*/2,
        /*max_interval_=*/60'000,
        /*jitter_=*/0.3);
    size_t retry_times = 0;
    while (true)
    {
        try
        {
            ckpt_ctx->storage.commit(ckpt_ctx);
            break;
        }
        catch (const Exception & e)
        {
            if (!isRetriableCommitError(e.code()) || stopped.test())
                throw;

            auto wait_ms = backoff_ms.backoff(retry_times++);
            LOG_WARNING(
                logger,
                "Commit of checkpoint epoch={} for query={} failed: {}, retrying after {}ms ...",
                ckpt_ctx->epoch,
                ckpt_ctx->qid,
                e.what(),
                wait_ms);

            sleepForMilliseconds(wait_ms);
        }
    }

    return commitCurrentCheckpointEpochWithLock(ckpt_ctx);
}

void CheckpointCoordinator::recover(
    const String & key, CheckpointContextPtr ckpt_ctx, std::function<void(VersionType version, ReadBuffer &)> do_recover, bool log) const
{
    /// Direct recovery from local storage
    auto ckpt = ckpt_ctx->storage.recover(key, ckpt_ctx);

    if (ckpt->type() != CheckpointType::File)
        throw Exception(
            ErrorCodes::RECOVER_CHECKPOINT_FAILED,
            "Dismatched checkpoint type for key={}, expected 'File' but got '{}'",
            key,
            ckpt->type());

    std::static_pointer_cast<FileCheckpoint>(ckpt)->recover([&](ReadBuffer & rb) { do_recover(ckpt->getVersion(), rb); }, log);
}

void CheckpointCoordinator::recover(
    UInt32 node_id, CheckpointContextPtr ckpt_ctx, std::function<void(VersionType version, ReadBuffer &)> do_recover) const
{
    return recover(fmt::format("{}", node_id), std::move(ckpt_ctx), std::move(do_recover));
}

CheckpointPtr CheckpointCoordinator::recover(UInt32 node_id, CheckpointContextPtr ckpt_ctx) const
{
    /// Direct recovery from local storage
    auto key = fmt::format("{}", node_id);
    return ckpt_ctx->storage.recover(key, ckpt_ctx);
}

void CheckpointCoordinator::recoverGraph(CheckpointContextPtr ckpt_ctx, std::function<void(VersionType, ReadBuffer &)> do_recover) const
{
    recover(GRAPH_CKPT_FILE, std::move(ckpt_ctx), std::move(do_recover));
}

bool CheckpointCoordinator::commitCurrentCheckpointEpochWithLock(CheckpointContextPtr ckpt_ctx)
{
    auto iter = queries.find(ckpt_ctx->qid);
    if (iter == queries.end())
    {
        LOG_INFO(logger, "Skip to commit epoch {}. The query has been deregistered", ckpt_ctx->epoch);
        return false;
    }

    if (iter->second->current_epoch != ckpt_ctx->epoch)
    {
        /// This can happen in the async replication path when the node steps down (e.g. quorum loss) and
        /// resetCurrentCheckpointEpoch() races ahead of the async task's completion.
        /// Treat as a stale / superseded completion: skip the commit and let the next checkpoint cycle recover.
        LOG_WARNING(
            logger,
            "Skip committing stale epoch={} for query={}, current_epoch={} last_epoch={}",
            ckpt_ctx->epoch,
            ckpt_ctx->qid,
            iter->second->current_epoch,
            iter->second->last_epoch);
        return false;
    }

    clearFullCheckpointRequest(ckpt_ctx);
    iter->second->prepareForNextEpoch();
    resetHeavyCheckpointingInProgress(ckpt_ctx->qid);
    return true;
}
}
