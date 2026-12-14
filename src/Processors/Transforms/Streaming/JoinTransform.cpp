#include <Processors/Transforms/Streaming/JoinTransform.h>

#include <Checkpoint/CheckpointContext.h>
#include <Interpreters/Streaming/HashJoin/joinKind.h>
#include <Interpreters/TableJoin.h>
#include <Common/logger_useful.h>
#include <base/ClockUtils.h>
#include <Common/logger_useful.h>

namespace DB
{
namespace Streaming
{
Block JoinTransform::transformHeader(Block header, const HashJoinPtr & join)
{
    join->transformHeader(header);
    return header;
}

JoinTransform::JoinTransform(
    Block left_input_header,
    Block right_input_header,
    Block output_header,
    HashJoinPtr join_,
    size_t transform_id_,
    size_t max_block_size_,
    UInt64 join_max_cached_bytes)
    : IProcessor({left_input_header, right_input_header}, {output_header}, ProcessorID::StreamingJoinTransformID)
    , join(std::move(join_))
    , transform_id(transform_id_)
    , max_block_size(max_block_size_)
    , output_header_chunk(outputs.front().getHeader().getColumns(), 0)
    , logger(getLogger("StreamingJoinTransform"))
    , input_ports_with_data{InputPortWithData{&inputs.front()}, InputPortWithData{&inputs.back()}}
    , last_log_ts(MonotonicMilliseconds::now())
{
    assert(join);

    /// We know the finalized left header, output header etc, post init HashJoin
    join->postInit(left_input_header, output_header, join_max_cached_bytes);

    range_bidirectional_hash_join = join->rangeBidirectionalHashJoin();
    bidirectional_hash_join = join->bidirectionalHashJoin();
}

/// For enrichment joins (non-bidirectional), the right-side keyed storage may have
/// historical data that must be fully loaded into the hash table before any left-side
/// data is processed. This method handles the backfill state machine entirely within
/// prepare(), keeping work() unchanged.
///
/// When a right-side chunk is pulled, we inspect it for backfill markers:
///   - HISTORICAL_DATA_START → enter Backfilling state
///   - HISTORICAL_DATA_END   → transition to Done
///   - Any other chunk while Pending → no backfill, transition to Done
///   - Right port finished while Pending/Backfilling → transition to Done
///
/// While state != Done, the left input (index 0) is held: not requested and not dispatched.
void JoinTransform::advanceBackfillState(const Chunk & right_chunk)
{
    switch (backfill_right_state)
    {
        case BackfillState::Pending:
        {
            if (right_chunk.isHistoricalDataStart())
            {
                backfill_right_state = BackfillState::Backfilling;
                LOG_INFO(logger, "Right-side backfill started for enrichment join");
            }
            else
            {
                /// First right-side chunk is not a START marker - no backfill.
                backfill_right_state = BackfillState::Done;
                LOG_INFO(logger, "Right-side has no backfill for enrichment join");
            }
        }
        break;

        case BackfillState::Backfilling:
        {
            if (right_chunk.isHistoricalDataEnd())
            {
                backfill_right_state = BackfillState::Done;
                LOG_INFO(logger, "Right-side backfill completed for enrichment join");
            }
            /// else: normal historical data chunk - let it through to work()/doJoin()
        }
        break;

        case BackfillState::Done:
        {
            break;
        }
    }
}

IProcessor::Status JoinTransform::prepare()
{
    auto & output = outputs.front();

    /// Check can output.
    if (output.isFinished())
    {
        for (auto & port_ctx : input_ports_with_data)
            port_ctx.input_port->close();

        return Status::Finished;
    }

    /// Do not disable inputs, so they can be executed in parallel.
    if (!output.canPush())
        return Status::PortFull;

    /// Push if we have data.
    if (!output_chunks.empty())
    {
        output.push(std::move(output_chunks.front()));
        output_chunks.pop_front();
        return Status::PortFull;
    }

    Status status = Status::NeedData;
    const bool can_consume_left = canConsumeLeftStream();

    /// A chunk held back by an update goes alone next round, otherwise steady updates from the other input starve it
    bool has_deferred_chunk = !required_update_processing_index && std::ranges::any_of(input_ports_with_data, [](const auto & data) {
        return data.input_chunk && !data.input_chunk.requestCheckpoint();
    });

    for (size_t i = 0; auto & input_port_with_data : input_ports_with_data)
    {
        /// Hold the left input (index 0) until right-side backfill is resolved.
        if (!can_consume_left && i == 0)
        {
            ++i;
            continue;
        }

        if (input_port_with_data.input_chunk)
        {
            /// In case, this input port request checkpoint, so we need wait for other inputs
            if (input_port_with_data.input_chunk.requestCheckpoint())
                continue;

            /// In case, this input need wait for another input processing next consecutive chunk done.
            if (required_update_processing_index.has_value() && *required_update_processing_index != i)
                continue;

            status = Status::Ready;
        }
        else if (input_port_with_data.input_port->isFinished())
        {
            output.finish();
            /// Close the other input port
            input_ports_with_data[(i + 1) % input_ports_with_data.size()].input_port->close();
            /// We like to execute last input chunk from the other input
            /// The next round prepare, we will find all inputs are finished, then return Finished status
            if (status != Status::Ready)
            {
                status = Status::Finished;
                break;
            }
        }
        else
        {
            input_port_with_data.input_port->setNeeded();

            if (!has_deferred_chunk && input_port_with_data.input_port->hasData())
            {
                input_port_with_data.input_chunk = input_port_with_data.input_port->pull(true);

                /// Inspect right-side chunks for backfill markers before dispatching to work().
                if (!can_consume_left && i == 1)
                    advanceBackfillState(input_port_with_data.input_chunk);

                status = Status::Ready;
            }
        }
        ++i;
    }

    /// Pin the input of a pending update as soon as it is pulled, otherwise the other input's chunk of this round observes it half-applied.
    /// Prefer the right input when both pull one, so the left probes the right side with its update applied
    if (!required_update_processing_index)
    {
        if (input_ports_with_data[1].input_chunk.isConsecutiveData())
            required_update_processing_index = 1;
        else if (input_ports_with_data[0].input_chunk.isConsecutiveData())
            required_update_processing_index = 0;
    }

    return status;
}

void JoinTransform::work()
{
    auto start_ns = MonotonicNanoseconds::now();
    uint64_t in_rows = 0;
    uint64_t in_bytes = 0;
    int64_t local_watermark = std::numeric_limits<int64_t>::max();

    bool has_watermark = false;
    bool has_data = false;
    UInt8 requested_checkpoint_num = 0;
    CheckpointContextPtr requested_ckpt;

    Chunks chunks;
    {
        /// Move out the input chunks
        assert(input_ports_with_data[0].input_chunk || input_ports_with_data[1].input_chunk);

        for (size_t i = 0; i < input_ports_with_data.size(); ++i)
        {
            auto & input_chunk = input_ports_with_data[i].input_chunk;
            if (input_chunk)
            {
                /// An update is a chain of chunks flagged consecutive and closed by an unflagged one, e.g. `-1` then `+1`
                /// So we have to process them together before processing another input
                /// NOTE: Assume the first retracted chunk of updated data always set RetractedDataFlag.
                if (required_update_processing_index.has_value())
                {
                    if (*required_update_processing_index != i)
                        continue;

                    if (!input_chunk.isConsecutiveData())
                        required_update_processing_index.reset();
                }

                if (input_chunk.hasWatermark())
                {
                    chassert(!required_update_processing_index && "Watermark should not be present when update processing is required");

                    auto input_chunk_watermark = input_chunk.getChunkContext()->getWatermark();

                    local_watermark = std::min(local_watermark, input_chunk_watermark);
                    has_watermark = true;
                }
                else if (input_chunk.requestCheckpoint())
                {
                    chassert(!required_update_processing_index && "Checkpoint request should not occur when update processing is required");

                    ++requested_checkpoint_num;
                    continue; /// keep in input_ports_with_data until all inputs checkpoint requested
                }

                if (input_chunk.hasRows())
                {
                    has_data = true;
                    in_rows += input_chunk.getNumRows();
                    in_bytes += input_chunk.bytes();
                }

                chunks[i].swap(input_chunk);
            }
        }

        /// All inputs request checkpoint
        if (requested_checkpoint_num == input_ports_with_data.size())
        {
            requested_ckpt = input_ports_with_data.front().input_chunk.getCheckpointContext();
            std::ranges::for_each(input_ports_with_data, [](auto & data) { data.input_chunk.clear(); });
        }
    }

    if (has_data)
        doJoin(std::move(chunks));

    /// If no output was produced, emit a heartbeat chunk.
    /// Skip the heartbeat when the next "consecutive" chunk must be processed,
    /// to avoid downstream aggregation to emit transitive results we don't want
    if (output_chunks.empty() && !required_update_processing_index)
        output_chunks.emplace_back(output_header_chunk.clone());

    /// Piggy-back watermark
    /// We only do this piggy-back once for the last output chunk if there is
    if (has_watermark)
    {
        chassert(!output_chunks.empty());
        setupWatermark(output_chunks.back(), local_watermark);
    }
    else if (requested_ckpt)
    {
        checkpoint(requested_ckpt);

        /// Propagate request checkpoint
        chassert(!output_chunks.empty());
        output_chunks.back().setCheckpointContext(std::move(requested_ckpt));
    }

    if (auto now = MonotonicMilliseconds::now(); now - last_log_ts >= log_metrics_interval_ms)
    {
        LOG_INFO(logger, "{}, watermark={}", join->metricsString(), watermark);
        last_log_ts = now;
    }

    metrics.processed_rows += in_rows;
    metrics.processed_bytes += in_bytes;
    metrics.processed_time_ns += MonotonicNanoseconds::now() - start_ns;
}

inline bool JoinTransform::setupWatermark(Chunk & chunk, int64_t local_watermark)
{
    /// Watermark shall never regress
    if (local_watermark > watermark)
    {
        watermark = local_watermark;

        /// Propagate it
        chunk.setWatermark(local_watermark);
        return true;
    }
    return false;
}

inline void JoinTransform::doJoin(Chunks chunks)
{
    if (range_bidirectional_hash_join)
    {
        rangeJoinBidirectionally(std::move(chunks));
    }
    else if (bidirectional_hash_join)
    {
        joinBidirectionally(std::move(chunks));
    }
    else
    {
        /// First insert right block to update the build-side hash table
        if (chunks[1].hasRows())
            join->insertRightBlock(input_ports_with_data[1].input_port->getHeader().cloneWithColumns(chunks[1].detachColumns()));

        /// Then use left block to join the right updated hash table
        /// Please note in this mode, right stream data only changes won't trigger join since left stream data is not buffered
        if (chunks[0].hasRows())
        {
            auto joined_block = input_ports_with_data[0].input_port->getHeader().cloneWithColumns(chunks[0].detachColumns());
            join->joinLeftBlock(joined_block);

            if (auto rows = joined_block.rows(); rows > 0)
                output_chunks.emplace_back(joined_block.getColumns(), rows);
        }
    }
}

inline void JoinTransform::joinBidirectionally(Chunks chunks)
{
    std::array<decltype(&Streaming::IHashJoin::insertLeftBlockAndJoin), 2> join_funcs
        = {&Streaming::IHashJoin::insertLeftBlockAndJoin, &Streaming::IHashJoin::insertRightBlockAndJoin};

    for (size_t i = 0; i < chunks.size(); ++i)
    {
        if (!chunks[i].hasRows())
            continue;

        auto block = input_ports_with_data[i].input_port->getHeader().cloneWithColumns(chunks[i].detachColumns());
        auto retracted_block = std::invoke(join_funcs[i], join.get(), block);

        /// First emit retracted block
        auto retracted_block_rows = retracted_block.rows();
        if (retracted_block_rows)
        {
            /// Don't watermark retracted chunk since we like the retracted chunk and the following result chunk
            /// to process in a consecutive way. For example, avoid emitting result right after processing retracted chunk
            /// but without processing the following result chunk. This will prevent transitive emit result we don't like
            /// to have usually.
            /// To have retracted chunk / result chunk processed consecutively, we can either concat them into one bigger
            /// chunk or use `consecutive` flag which we use here.
            auto chunk_ctx = ChunkContext::create();
            chunk_ctx->setConsecutiveDataFlag();
            output_chunks.emplace_back(retracted_block.getColumns(), retracted_block_rows, nullptr, std::move(chunk_ctx));
        }

        if (block.rows())
            output_chunks.emplace_back(block.getColumns(), block.rows());
    }
}

inline void JoinTransform::rangeJoinBidirectionally(Chunks chunks)
{
    std::array<decltype(&Streaming::IHashJoin::insertLeftBlockToRangeBucketsAndJoin), 2> join_funcs
        = {&Streaming::IHashJoin::insertLeftBlockToRangeBucketsAndJoin, &Streaming::IHashJoin::insertRightBlockToRangeBucketsAndJoin};

    for (size_t i = 0; i < chunks.size(); ++i)
    {
        if (!chunks[i].hasRows())
            continue;

        auto block = input_ports_with_data[i].input_port->getHeader().cloneWithColumns(chunks[i].detachColumns());
        auto joined_blocks = std::invoke(join_funcs[i], join.get(), block);

        for (auto & joined_block : joined_blocks)
        {
            auto rows = joined_block.rows();
            if (rows)
                output_chunks.emplace_back(joined_block.detachColumns(), rows);
        }
    }
}

void JoinTransform::onCancel() noexcept
{
    try
    {
        join->cancel();
    }
    catch (...)
    {
        tryLogCurrentException(logger, "Error occurs on cancellation.");
    }
}

String JoinTransform::getName() const
{
    switch (join->type())
    {
        case HashJoinType::Memory:
            return "StreamingJoinTransform";
        case HashJoinType::Hybrid:
            return "HybridStreamingJoinTransform";
    }
}

}
}
