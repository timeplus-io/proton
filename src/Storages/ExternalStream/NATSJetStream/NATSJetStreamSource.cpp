#include <Storages/ExternalStream/NATSJetStream/NATSJetStreamSource.h>

#if USE_NATSIO

#include <Checkpoint/CheckpointContext.h>
#include <Checkpoint/CheckpointCoordinator.h>
#include <Columns/ColumnMap.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/NATSJetStream/NATSJetStream.h>
#include <Storages/SeekToInfo.h>
#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <Common/ProtonCommon.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#include <nats.h>

namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_RECEIVE_MESSAGE;
extern const int RECOVER_CHECKPOINT_FAILED;
}

namespace ExternalStream
{

NATSJetStreamSource::StallDetector::StallDetector(UInt64 timeout_ms_, LoggerPtr logger_)
    : timeout_ms(timeout_ms_), logger(std::move(logger_))
{
}

void NATSJetStreamSource::StallDetector::checkAndHandleStall(NATSJetStreamSource & source)
{
    if (timeout_ms == 0)
        return;

    if (timer.elapsedMilliseconds() < timeout_ms)
        return;

    auto last_processed_sn = source.lastProcessedSN();

    /// If we've made progress since last check, reset timers
    if (last_processed_sn != recorded_last_processed_sn)
    {
        recorded_last_processed_sn = last_processed_sn;
        timer.restart();
        caught_up_timer.restart();
        return;
    }

    /// If we haven't consumed any messages at all and there may be no messages, use a longer timeout
    if (last_processed_sn <= 0 && caught_up_timer.elapsedMilliseconds() < 10 * timeout_ms)
        return;

    /// Before considering it is stuck, query the broker to fetch the up-to-date high watermark offset to compare it with recorded_processed_sn
    /// Because we want to avoid meaningless recreation as much as possible.
    auto offsets = source.storage->getWatermarkOffsets();
    if (offsets.second > 0 && recorded_last_processed_sn >= offsets.second)
        return;

    if (source.subscription)
    {
        natsSubscription_Drain(source.subscription);
        natsSubscription_Destroy(source.subscription);
        source.subscription = nullptr;
    }

    /// Recreate subscription
    SeekToInfoPtr seek_info;
    if (recorded_last_processed_sn > 0)
    {
        seek_info = std::make_shared<SeekToInfo>(fmt::format("{}", recorded_last_processed_sn + 1));
        LOG_INFO(
            logger,
            "Consumer seemed stalled at sn={} for more than {} ms, recreating subscription starting at {}",
            recorded_last_processed_sn,
            timeout_ms,
            recorded_last_processed_sn + 1);
    }
    else
    {
        seek_info = source.seek_to_info;
        LOG_INFO(
            logger,
            "Consumer seemed stalled for more than {} ms and received no messages. Recreating subscription with query setting seek_to='{}'",
            timeout_ms,
            seek_info->getSeekTo());
    }
    source.subscription = source.storage->createPullSubscription(*seek_info);
    reset();
}

void NATSJetStreamSource::StallDetector::onProgress()
{
    timer.restart();
    caught_up_timer.restart();
}

void NATSJetStreamSource::StallDetector::reset()
{
    recorded_last_processed_sn = -1;
    timer.restart();
    caught_up_timer.restart();
}

NATSJetStreamSource::NATSJetStreamSource(
    const Block & header_,
    const StorageSnapshotPtr & storage_snapshot_,
    bool is_streaming_,
    const String & data_format_,
    const FormatSettings & format_settings,
    SeekToInfoPtr seek_to_info_,
    std::shared_ptr<NATSJetStream> storage_,
    size_t max_block_size_,
    UInt64 stall_timeout_ms,
    ExternalStreamCounterPtr counter,
    LoggerPtr logger_,
    const ContextPtr & context_)
    : Streaming::ISource(header_, true, logger_, ProcessorID::NATSJetStreamSourceID)
    , ExternalStreamSource(header_, storage_snapshot_, max_block_size_, context_)
    , virtual_col_value_functions(header.columns(), nullptr)
    , virtual_col_types(header.columns(), nullptr)
    , storage(std::move(storage_))
    , seek_to_info(std::move(seek_to_info_))
    , current_subject(storage->getSubject())
    , ignore_format_errors(format_settings.ignore_parsing_errors)
    , data_format(data_format_)
    , stall_detector(stall_timeout_ms, logger_)
    , external_stream_counter(std::move(counter))
{
    chassert(external_stream_counter);
    chassert(seek_to_info);

    setStreaming(is_streaming_);
    setDescription(fmt::format("subject={} stream={}", current_subject, storage->getStreamName()));

    if (auto batch_count = context_->getSettingsRef().record_consume_batch_count; batch_count != 0)
        generate_batch_count = batch_count;

    if (auto consume_timeout = context_->getSettingsRef().record_consume_timeout_ms; consume_timeout != 0)
        record_consume_timeout_ms = static_cast<Int32>(consume_timeout.value);

    header_chunk = Chunk(header.getColumns(), 0);

    getPhysicalHeader();
    std::tie(format_executor, format_batch_executor) = getInputFormatExecutor(data_format_, format_settings);
}

NATSJetStreamSource::~NATSJetStreamSource()
{
    if (subscription)
    {
        natsSubscription_Drain(subscription);
        natsSubscription_Destroy(subscription);
        subscription = nullptr;
    }
}

void NATSJetStreamSource::getPhysicalHeader()
{
    auto non_virtual_header = storage_snapshot->metadata->getSampleBlockNonMaterialized();

    for (size_t pos = 0; const auto & column : header)
    {
        /// _tp_message_headers: extracts NATS message headers as Map(String, String)
        if (column.name == ProtonConsts::RESERVED_MESSAGE_HEADERS)
        {
            virtual_col_value_functions[pos] = [](natsMsg * msg) -> Field {
                Map result;

                const char ** keys = nullptr;
                SCOPE_EXIT(free(keys));
                int num_keys = 0;
                natsStatus status = natsMsgHeader_Keys(msg, &keys, &num_keys);

                if (status != NATS_OK || !keys || num_keys == 0)
                    return result;

                result.reserve(num_keys);
                for (int i = 0; i < num_keys; ++i)
                {
                    const char * value = nullptr;
                    if (natsMsgHeader_Get(msg, keys[i], &value) == NATS_OK && value)
                        result.push_back(Tuple{String(keys[i]), String(value)});
                    else
                        result.push_back(Tuple{String(keys[i]), String("null")});
                }
                return result;
            };
            virtual_col_types[pos] = column.type;
        }
        /// _tp_time: NATS message timestamp
        else if (column.name == ProtonConsts::RESERVED_EVENT_TIME)
        {
            virtual_col_value_functions[pos] = [](natsMsg * msg) -> Field {
                jsMsgMetaData * meta = nullptr;
                if (natsMsg_GetMetaData(&meta, msg) == NATS_OK && meta)
                {
                    int64_t ts_ns = meta->Timestamp;
                    jsMsgMetaData_Destroy(meta);
                    if (ts_ns > 0)
                        return Decimal64(ts_ns / 1'000'000); /// ns -> ms
                }
                return Decimal64();
            };
            virtual_col_types[pos] = column.type;
        }
        /// _tp_append_time
        else if (column.name == ProtonConsts::RESERVED_APPEND_TIME)
        {
            virtual_col_value_functions[pos] = [](natsMsg * msg) -> Field {
                jsMsgMetaData * meta = nullptr;
                if (natsMsg_GetMetaData(&meta, msg) == NATS_OK && meta)
                {
                    int64_t ts_ns = meta->Timestamp;
                    jsMsgMetaData_Destroy(meta);
                    if (ts_ns > 0)
                        return Decimal64(ts_ns / 1'000'000); /// ns -> ms
                }
                return Decimal64();
            };
            virtual_col_types[pos] = column.type;
        }
        /// _tp_process_time
        else if (column.name == ProtonConsts::RESERVED_PROCESS_TIME)
        {
            virtual_col_value_functions[pos] = [](natsMsg *) -> Field { return Decimal64(UTCMilliseconds::now()); };
            virtual_col_types[pos] = column.type;
        }
        /// _tp_shard: always 0 for NATS JetStream
        else if (column.name == ProtonConsts::RESERVED_SHARD)
        {
            virtual_col_value_functions[pos] = [](natsMsg *) -> Field { return Int64(0); };
            virtual_col_types[pos] = column.type;
        }
        /// _tp_sn: stream sequence number
        else if (column.name == ProtonConsts::RESERVED_EVENT_SEQUENCE_ID)
        {
            virtual_col_value_functions[pos] = [](natsMsg * msg) -> Field {
                jsMsgMetaData * meta = nullptr;
                if (natsMsg_GetMetaData(&meta, msg) == NATS_OK && meta)
                {
                    auto seq = static_cast<Int64>(meta->Sequence.Stream);
                    jsMsgMetaData_Destroy(meta);
                    return seq;
                }
                return Int64(0);
            };
            virtual_col_types[pos] = column.type;
        }
        /// _nats_subject
        else if (column.name == "_nats_subject")
        {
            virtual_col_value_functions[pos] = [](natsMsg * msg) -> Field { return String(natsMsg_GetSubject(msg)); };
            virtual_col_types[pos] = column.type;
        }
        else
        {
            /// Unknown column — physical
            physical_header.insert(column);
        }

        ++pos;
    }

    request_virtual_columns = std::ranges::any_of(virtual_col_types, [](auto type_ptr) { return type_ptr != nullptr; });

    /// Clients like to read virtual columns only, add the first physical column so we know row count
    if (physical_header.columns() == 0)
    {
        const auto & physical_columns = storage_snapshot->getColumns(GetColumnsOptions::Ordinary);
        const auto & physical_column = physical_columns.front();
        physical_header.insert({physical_column.type->createColumn(), physical_column.type, physical_column.name});
    }
}

void NATSJetStreamSource::parseMessage(natsMsg * msg)
{
    assert(format_executor);

    const char * data = natsMsg_GetData(msg);
    int data_len = natsMsg_GetDataLength(msg);

    if (!data || data_len <= 0)
        return;

    ReadBufferFromMemory buffer(data, static_cast<size_t>(data_len));
    auto new_rows = format_executor->execute(buffer);

    if (new_rows == 0u)
        return;

    auto result_block = physical_header.cloneWithColumns(format_executor->getResultColumns());
    MutableColumns new_data(result_block.mutateColumns());

    if (!request_virtual_columns)
    {
        if (!current_batch.empty())
        {
            /// Merge all data in the current batch into the same chunk
            for (size_t pos = 0; pos < current_batch.size(); ++pos)
                current_batch[pos]->insertRangeFrom(*new_data[pos], 0, new_rows);
        }
        else
        {
            current_batch = std::move(new_data);
        }
    }
    else
    {
        /// Slow path: interleave virtual columns
        if (!current_batch.empty())
        {
            assert(current_batch.size() == virtual_col_value_functions.size());

            for (size_t i = 0, j = 0, n = virtual_col_value_functions.size(); i < n; ++i)
            {
                if (!virtual_col_value_functions[i])
                {
                    /// non-virtual column: physical or calculated
                    current_batch[i]->insertRangeFrom(*new_data[j], 0, new_rows);
                    ++j;
                }
                else
                {
                    current_batch[i]->insertMany(virtual_col_value_functions[i](msg), new_rows);
                }
            }
        }
        else
        {
            for (size_t i = 0, j = 0, n = virtual_col_value_functions.size(); i < n; ++i)
            {
                if (!virtual_col_value_functions[i])
                {
                    current_batch.push_back(std::move(new_data[j]));
                    ++j;
                }
                else
                {
                    auto column = virtual_col_types[i]->createColumn();
                    column->insertMany(virtual_col_value_functions[i](msg), new_rows);
                    current_batch.push_back(std::move(column));
                }
            }
        }
    }
}

size_t NATSJetStreamSource::parseMessagesInBatch(const std::vector<natsMsg *> & messages)
{
    /// Calculate total bytes and reserve buffer
    size_t total_bytes = 0;
    for (const auto * msg : messages)
        total_bytes += natsMsg_GetDataLength(msg);

    batch_buffer.clear();
    batch_buffer.reserve(total_bytes + (data_format == "ProtobufSingle" ? messages.size() * 2 : 0) + 128);

    SCOPE_EXIT({
        /// Prevent buffer from keeping growing indefinitely
        if (batch_buffer.capacity() > 64 * 1024 * 1024)
        {
            LOG_INFO(
                logger,
                "Messages buffer is cleared to release memory: subject={} capacity={}",
                current_subject,
                batch_buffer.capacity());

            std::string empty;
            batch_buffer.swap(empty);
        }
    });

    /// Write messages to buffer
    WriteBufferFromString wb(batch_buffer);
    for (const auto * msg : messages)
    {
        StringRef msg_ref{natsMsg_GetData(msg), static_cast<size_t>(natsMsg_GetDataLength(msg))};
        /// Protobuf format should have varint message length as delimiter
        if (data_format == "ProtobufSingle")
            writeStringBinary(msg_ref, wb);
        else
            writeString(msg_ref, wb);
    }
    wb.finalize();

    /// Execute parsing
    ReadBufferFromMemory rb(batch_buffer);
    return format_batch_executor->execute(rb);
}

MutableColumns NATSJetStreamSource::generateVirtualColumns(const std::vector<natsMsg *> & messages)
{
    MutableColumns virtual_cols;
    virtual_cols.reserve(virtual_col_value_functions.size());

    for (size_t pos = 0; pos < virtual_col_value_functions.size(); ++pos)
    {
        if (virtual_col_value_functions[pos])
        {
            auto column = virtual_col_types[pos]->createColumn();
            column->reserve(messages.size());
            for (auto * msg : messages)
                column->insert(virtual_col_value_functions[pos](msg));
            virtual_cols.push_back(std::move(column));
        }
    }

    return virtual_cols;
}

Chunk NATSJetStreamSource::generate()
{
    if (isCancelled())
        return {};

    if (unlikely(reached_the_end))
        return {};

    if (consume_exception)
        consume_exception->rethrow();

    /// Lazy initialization of subscription on first generate() call
    if (!start_consume_flag.test_and_set())
    {
        subscription = storage->createPullSubscription(*seek_to_info);
        if (!is_streaming)
        {
            auto [_, high] = storage->getWatermarkOffsets();
            if (high > 0)
                high_watermark = high;
        }

        LOG_INFO(
            logger,
            "Created NATS JetStream pull subscription: stream='{}' subject='{}' seek_to='{}'",
            storage->getStreamName(),
            current_subject,
            seek_to_info->getSeekTo());
    }


    Stopwatch stopwatch;
    auto timeout_ms = record_consume_timeout_ms;

    /// Phase 1: Fetch messages
    std::vector<natsMsgList> msg_lists;
    SCOPE_EXIT({
        for (auto & msg_list : msg_lists)
            natsMsgList_Destroy(&msg_list);
    });

    std::vector<natsMsg *> messages;
    messages.reserve(generate_batch_count);
    /// NATS JetStream sequence number starts from 1
    Int64 first_sn = 0;
    Int64 last_sn = 0;
    Int64 read_bytes = 0;

    while (timeout_ms > 0 && messages.size() < generate_batch_count && !isCancelled() && !reached_the_end)
    {
        auto & msg_list = msg_lists.emplace_back(natsMsgList{.Msgs=nullptr, .Count = 0});

        jsFetchRequest fetch_req;
        jsFetchRequest_Init(&fetch_req);
        fetch_req.Batch = generate_batch_count - messages.size();
        fetch_req.Expires = static_cast<int64_t>(timeout_ms) * 1'000'000;  /// ms->ns

        natsStatus status = natsSubscription_FetchRequest(&msg_list, subscription, &fetch_req);

        /// Handle timeout / no-message scenarios
        if (status == NATS_TIMEOUT || (status == NATS_OK && msg_list.Count == 0))
        {
            /// Quit non-streaming query for safety
            if (!is_streaming && messages.empty())
                reached_the_end = true;
            break;
        }

        if (status != NATS_OK)
        {
            throw Exception(
                ErrorCodes::CANNOT_RECEIVE_MESSAGE,
                "Failed to fetch messages from NATS JetStream: stream='{}' subject='{}': {}",
                storage->getStreamName(),
                current_subject,
                natsStatus_GetText(status));
        }

        for (int i = 0; i < msg_list.Count; ++i)
        {
            natsMsg * msg = msg_list.Msgs[i];
            if (unlikely(!msg))
                continue;

            messages.push_back(msg);
            read_bytes += natsMsg_GetDataLength(msg);

            jsMsgMetaData * meta = nullptr;
            SCOPE_EXIT(jsMsgMetaData_Destroy(meta));
            if (likely(natsMsg_GetMetaData(&meta, msg) == NATS_OK) && meta)
            {
                last_sn = meta->Sequence.Stream;
                if (first_sn == 0)
                    first_sn = last_sn;

                if (!is_streaming && last_sn >= high_watermark)
                    reached_the_end = true;
            }
        }

        timeout_ms = record_consume_timeout_ms - static_cast<Int32>(stopwatch.elapsedMilliseconds());
    }

    if (messages.empty())
    {
        /// No new message fetched
        stall_detector.checkAndHandleStall(*this);
        return header_chunk.clone();
    }

    /// Phase 2: Parse messages
    current_batch.clear();
    current_batch.reserve(header.columns());

    /// Try batch parsing first if available
    bool batch_parse_succeed = false;
    if (format_batch_executor)
    {
        try
        {
            auto rows = parseMessagesInBatch(messages);
            batch_parse_succeed = true;

            if (!request_virtual_columns)
            {
                current_batch = format_batch_executor->getResultColumns();
            }
            else
            {
                /// Check if rows match message count (each message = one row assumption)
                if (rows == messages.size())
                {
                    auto physical_cols = format_batch_executor->getResultColumns();
                    auto virtual_cols = generateVirtualColumns(messages);

                    /// Merge physical and virtual columns
                    current_batch.reserve(header.columns());
                    for (size_t pos = 0, physical_idx = 0, virtual_idx = 0; pos < header.columns(); ++pos)
                    {
                        if (!virtual_col_value_functions[pos])
                            current_batch.push_back(std::move(physical_cols[physical_idx++]));
                        else
                            current_batch.push_back(std::move(virtual_cols[virtual_idx++]));
                    }
                }
                else
                {
                    /// Rows don't match message count, fall back to parse one by one
                    LOG_WARNING(
                        logger,
                        "Batch parsing sequence ({}-{}) result row count is different than message count while virtual columns are "
                        "required. Disabled the batch parsing.",
                        first_sn,
                        last_sn);

                    format_batch_executor->getResultColumns();
                    format_batch_executor = nullptr;

                    batch_parse_succeed = false;
                    current_batch.clear();
                }
            }
        }
        catch (...)
        {
            tryLogCurrentException(logger, "Batch parse failed");
            /// Fall back to per-message parse
            current_batch.clear();
            batch_parse_succeed = false;
        }
    }

    if (!batch_parse_succeed)
    {
        /// Reset format executor
        if (format_batch_executor)
            format_batch_executor->getResultColumns();

        /// Parse individually
        for (auto * msg : messages)
        {
            try
            {
                parseMessage(msg);
            }
            catch (Exception & ex)
            {
                external_stream_counter->addReadFailed(1);
                String msg_info = fmt::format("subject={} sequence={}", natsMsg_GetSubject(msg), natsMsg_GetSequence(msg));

                if (ignore_format_errors)
                {
                    LOG_ERROR(logger, "Failed to parse message {{{}}}: {}", msg_info, ex.displayText());
                    continue;
                }
                else
                {
                    ex.addMessage("Failed to parse message {{{}}}", msg_info);
                    consume_exception.emplace(std::move(ex));
                    break;
                }
            }
        }
    }

    /// Phase 3: Handle resulting batch
    if (first_sn > 0)
        setLastProcessedSNRange({.start = first_sn, .end = last_sn});

    if (!messages.empty())
    {
        stall_detector.onProgress();
        external_stream_counter->addReadBytes(read_bytes);
    }
    
    if (!current_batch.empty())
    {
        const auto rows = current_batch[0]->size();
        external_stream_counter->addReadRows(rows);
        return {std::move(current_batch), rows};
    }

    return header_chunk.clone();
}

std::pair<Int64, Int64> NATSJetStreamSource::sequenceRange() const
{
    return storage->getWatermarkOffsets();
}

void NATSJetStreamSource::doCheckpoint(CheckpointContextPtr ckpt_ctx_)
{
    ckpt_ctx_->coordinator->checkpoint(getVersion(), getLogicID(), ckpt_ctx_, [&](WriteBuffer & wb) {
        writeStringBinary(current_subject, wb);
        writeIntBinary<Int64>(lastProcessedSN(), wb);
    });

    LOG_INFO(logger, "Saved checkpoint subject='{}' sn={}", current_subject, lastProcessedSN());
}

void NATSJetStreamSource::doRecover(CheckpointContextPtr ckpt_ctx_)
{
    ckpt_ctx_->coordinator->recover(getLogicID(), ckpt_ctx_, [&](VersionType, ReadBuffer & rb) {
        if (rb.eof())
        {
            LOG_INFO(logger, "No checkpoint to recover");
            return;
        }

        String recovered_subject;
        readStringBinary(recovered_subject, rb);

        if (recovered_subject != current_subject)
            throw Exception(
                ErrorCodes::RECOVER_CHECKPOINT_FAILED,
                "Found mismatched NATS subject. recovered={}, current={}",
                recovered_subject,
                current_subject);

        Int64 recovered_sn;
        readIntBinary<Int64>(recovered_sn, rb);
        setLastCheckpointSN(recovered_sn);

        LOG_INFO(logger, "Recovered checkpoint subject='{}' last_sn={}", recovered_subject, recovered_sn);
    });
}

void NATSJetStreamSource::doResetStartSN(Int64 sn)
{
    /// Only called during MV recover before consuming starts
    if (start_consume_flag.test())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected SN reset ({}), consumer had already started", sn);

    LOG_INFO(logger, "Reset start SN to {}", sn);
    seek_to_info = std::make_shared<SeekToInfo>(fmt::format("{}", sn));
}

Strings NATSJetStreamSource::doFetchData(const Streaming::SequenceRange & sn_range)
{
    auto start = sn_range.start;
    auto end = sn_range.end;

    auto count = end - start + 1;
    if (count < 1)
        return {};

    LOG_INFO(logger, "Fetching data sn_range=({}, {}) actual_range=({},{}) count={}", sn_range.start, sn_range.end, start, end, count);
    Strings results;
    results.reserve(count);

    /// Create a subscription starting at the specific sequence for fetching
    auto fetch_seek_info = std::make_shared<SeekToInfo>(fmt::format("{}", start));
    auto * fetch_sub = storage->createPullSubscription(*fetch_seek_info);
    SCOPE_EXIT_SAFE({
        natsSubscription_Drain(fetch_sub);
        natsSubscription_Destroy(fetch_sub);
        fetch_sub = nullptr;
    });

    int64_t last_sn = start - 1;
    while (last_sn < end)
    {
        natsMsgList msg_list;
        memset(&msg_list, 0, sizeof(natsMsgList));
        SCOPE_EXIT({ natsMsgList_Destroy(&msg_list); });

        jsFetchRequest fetch_req;
        jsFetchRequest_Init(&fetch_req);
        fetch_req.Batch = static_cast<int>(count > 128 ? 128 : count);
        fetch_req.Expires = record_consume_timeout_ms * 1'000'000LL;

        natsStatus status = natsSubscription_FetchRequest(&msg_list, fetch_sub, &fetch_req);

        if (status != NATS_OK)
            throw Exception(ErrorCodes::CANNOT_RECEIVE_MESSAGE, "Failed to fetch data from NATS JetStream: {}", natsStatus_GetText(status));

        if (msg_list.Count == 0)
            break;

        for (int i = 0; i < msg_list.Count; ++i)
        {
            natsMsg * msg = msg_list.Msgs[i];
            if (!msg)
                continue;

            last_sn = static_cast<int64_t>(natsMsg_GetSequence(msg));
            if (last_sn >= start && last_sn <= end)
            {
                const char * data = natsMsg_GetData(msg);
                int data_len = natsMsg_GetDataLength(msg);
                if (data && data_len > 0)
                    results.emplace_back(data, data_len);
            }
            natsMsg_Ack(msg, nullptr);
        }
    }

    return results;
}

} /// namespace ExternalStream

} /// namespace DB

#endif
