#include <Storages/ExternalStream/NATSJetStream/NATSJetStreamSink.h>

#if USE_NATSIO

#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Interpreters/Context.h>
#include <Storages/ExternalStream/NATSJetStream/NATSJetStream.h>
#include <base/sleep.h>
#include <Common/Exception.h>
#include <Common/ProtonCommon.h>


namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_CONNECT_SERVER;
extern const int TIMEOUT_EXCEEDED;
extern const int UNSUPPORTED;
}

namespace ExternalStream
{

namespace
{

/// Extract NATS message headers from Map(String, String) column
std::unordered_map<String, String> getHeaders(const IColumn & column, size_t row)
{
    const auto & column_map = assert_cast<const ColumnMap &>(column);
    const auto & column_array = column_map.getNestedColumn();
    const auto & offsets = column_array.getOffsets();
    size_t offset = (row > 0) ? offsets[row - 1] : 0;
    size_t next_offset = offsets[row];
    size_t row_count = next_offset - offset;
    const auto & nested_columns = column_map.getNestedData();
    const auto & keys_column = nested_columns.getColumn(0);
    const auto & values_column = nested_columns.getColumn(1);

    std::unordered_map<String, String> headers;
    headers.reserve(row_count);
    for (size_t i = offset; i < next_offset; ++i)
        headers.emplace(keys_column.getDataAt(i), values_column.getDataAt(i));
    return headers;
}

/// Get message key (dynamic NATS subject) from column
String getKey(const IColumn & column, size_t row)
{
    if (column.isNullable())
    {
        const auto & col = assert_cast<const ColumnNullable &>(column);
        if (col.isNullAt(row))
            return "";
        return getKey(col.getNestedColumn(), row);
    }

    return String(column.getDataAt(row).data, column.getDataAt(row).size);
}

} /// anonymous namespace

NATSJetStreamSink::NATSJetStreamSink(
    NATSJetStream & storage,
    const Block & header,
    ExternalStreamCounterPtr external_stream_counter_,
    LoggerPtr logger_,
    ContextPtr context)
    : SinkToStorage(header, ProcessorID::NATSJetStreamSinkID)
    , subject(storage.getSubject())
    , one_message_per_row(storage.produceOneMessagePerRow())
    , flush_timeout_ms(std::max<UInt64>(context->getSettingsRef().insert_timeout_ms, 15'000))
    , checkpoint_timeout_ms(context->getSettingsRef().insert_timeout_ms)
    , external_stream_counter(std::move(external_stream_counter_))
    , logger(std::move(logger_))
{
    const auto & data_format = storage.dataFormat();
    assert(!data_format.empty());

    Block output_header = header;

    /// Check if has `_tp_time` column
    if (auto pos = output_header.tryGetPositionByName(ProtonConsts::RESERVED_EVENT_TIME); pos)
        throw Exception(ErrorCodes::UNSUPPORTED, "Can not insert _tp_time since NATS internal message timestamp can not be overwrite");

    /// `_nats_subject` should not be part of the message payload — used for subject routing
    if (auto pos = output_header.tryGetPositionByName("_nats_subject"); pos)
    {
        subject_column_pos = pos;
        output_header.erase(*pos);
    }

    /// `_tp_message_headers` should not be part of the message payload
    if (auto pos = output_header.tryGetPositionByName(ProtonConsts::RESERVED_MESSAGE_HEADERS); pos)
    {
        headers_column_pos = pos;
        output_header.erase(*pos);
    }

    auto max_rows_per_message = context->getSettingsRef().max_insert_block_size.value;
    if (one_message_per_row)
        max_rows_per_message = 1;

    format_executor = std::make_unique<MessageQueueFormatExecutor>(
        output_header,
        data_format,
        storage.getFormatSettings(context),
        max_rows_per_message,
        0, /// max_message_size: unlimited for NATS
        context);
    format_executor->start();

    /// Create a per-sink JetStream context with async ack handler.
    /// Each sink needs its own jsCtx because the ack callback is configured at context creation time.
    natsConnection * nc = storage.getConnection();
    jsOptions js_opts;
    jsOptions_Init(&js_opts);
    js_opts.PublishAsync.AckHandler = onPubAck;
    js_opts.PublishAsync.AckHandlerClosure = this;

    natsStatus status = natsConnection_JetStream(&js_context, nc, &js_opts);
    if (status != NATS_OK)
    {
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to create JetStream context for async publishing: {}",
            natsStatus_GetText(status));
    }
}

NATSJetStreamSink::~NATSJetStreamSink()
{
    try
    {
        onFinish();
    }
    catch (...)
    {
        tryLogCurrentException(logger, "Error during NATS JetStream sink cleanup");
    }

    if (js_context)
    {
        jsCtx_Destroy(js_context);
        js_context = nullptr;
    }
}

void NATSJetStreamSink::sendMessage(const String & message, ColumnPtr subject_col, ColumnPtr headers_col)
{
    const char * publish_subject = subject.c_str();
    String dynamic_subject;

    if (subject_col)
    {
        dynamic_subject = getKey(*subject_col, current_batch_row);
        if (!dynamic_subject.empty())
            publish_subject = dynamic_subject.c_str();
    }

    /// Create NATS message with headers
    natsMsg * nats_msg = nullptr;
    SCOPE_EXIT(natsMsg_Destroy(nats_msg));

    natsStatus status = natsMsg_Create(&nats_msg, publish_subject, nullptr, message.data(), static_cast<int>(message.size()));
    if (status != NATS_OK)
    {
        external_stream_counter->addWrittenFailed(1);
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to create NATS message for subject '{}': {}",
            publish_subject,
            natsStatus_GetText(status));
    }

    /// Set headers from _tp_message_headers column
    if (headers_col)
    {
        auto headers = getHeaders(*headers_col, current_batch_row);
        for (const auto & [k, v] : headers)
            natsMsgHeader_Set(nats_msg, k.c_str(), v.c_str());
    }

    ++current_batch_row;

    /// Publish asynchronously — on success, the library takes ownership of nats_msg and sets the pointer to NULL.
    /// The SCOPE_EXIT above calls natsMsg_Destroy, which is a no-op on NULL.
    status = js_PublishMsgAsync(js_context, &nats_msg, nullptr);
    if (status != NATS_OK)
    {
        /// js_PublishMsgAsync failed to enqueue — library did NOT take ownership, nats_msg is still valid.
        ++state.error_count;
        state.last_error_code.store(static_cast<int32_t>(status));
        external_stream_counter->addWrittenFailed(1);
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to publish message to JetStream subject '{}': {}",
            publish_subject,
            natsStatus_GetText(status));
    }

    ++state.outstanding;
    external_stream_counter->addWrittenBytes(message.size());
    external_stream_counter->addWrittenRows(1);
}

void NATSJetStreamSink::consume(Chunk chunk)
{
    if (!chunk.hasRows())
        return;

    if (unlikely(is_finished.test()))
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "NATSJetStreamSink cannot consume data because the sink has stopped");

    auto block = getHeader().cloneWithColumns(chunk.detachColumns());

    current_batch_row = 0;

    /// Extract virtual columns before erasing. Collect positions to erase
    /// in descending order so earlier erases don't shift later positions.
    ColumnPtr subject_column{nullptr};
    ColumnPtr headers_column{nullptr};

    if (subject_column_pos)
    {
        subject_column.swap(block.getByPosition(*subject_column_pos).column);
        block.erase(*subject_column_pos);
    }

    if (headers_column_pos)
    {
        headers_column.swap(block.getByPosition(*headers_column_pos).column);
        block.erase(*headers_column_pos);
    }

    format_executor->execute(
        block,
        [this, &subject_column, &headers_column](const String & message, size_t) {
            sendMessage(message, subject_column, headers_column);
        },
        /*flush_at_the_end=*/true);
}

void NATSJetStreamSink::onFinish()
{
    if (is_finished.test_and_set())
        return;

    LOG_INFO(logger, "Stopping NATS JetStream sink: subject='{}'", subject);

    format_executor->finish();

    /// if there are no outstanding messages, no need to do flushing
    if (outstandingMessages() == 0)
        return;

    /// Make sure all outstanding async publishes are acknowledged.
    jsPubOptions pub_opts;
    jsPubOptions_Init(&pub_opts);
    pub_opts.MaxWait = static_cast<int64_t>(flush_timeout_ms);

    natsStatus status = js_PublishAsyncComplete(js_context, &pub_opts);
    if (status != NATS_OK)
    {
        LOG_ERROR(logger, "Failed to complete async publishes: {}", natsStatus_GetText(status));

        /// Clean up the pending messages.
        natsMsgList pending;
        status = js_PublishAsyncGetPendingList(&pending, js_context);
        if (status == NATS_OK)
        {
            // Calling this will release memory allocated to hold the
            // array of messages but also call natsMsg_Destroy on all
            // messages still present in the array.
            natsMsgList_Destroy(&pending);
        }
    }

    if (state.last_error_code.load() != 0)
        LOG_ERROR(
            logger,
            "Failed to send messages, last_error={}",
            natsStatus_GetText(static_cast<natsStatus>(state.last_error_code.load())));

    if (outstandingMessages() > 0)
        LOG_ERROR(
            logger,
            "Not all messages were acknowledged: outstanding={} acked={} errors={}",
            state.outstanding.load(),
            state.acked.load(),
            state.error_count.load());
}

void NATSJetStreamSink::onPubAck(jsCtx *, natsMsg * msg, jsPubAck * pa, jsPubAckErr * pae, void * closure)
{
    auto * sink = static_cast<NATSJetStreamSink *>(closure);
    sink->onPubAck(pa, pae);
    natsMsg_Destroy(msg);
}

void NATSJetStreamSink::onPubAck(jsPubAck * pa, jsPubAckErr * pae)
{
    if (pa != nullptr)
    {
        ++state.acked;
    }
    else if (pae != nullptr)
    {
        state.last_error_code.store(static_cast<int32_t>(pae->Err));
        ++state.error_count;
    }
}

void NATSJetStreamSink::doCheckpoint(CheckpointContextPtr context)
{
    Stopwatch timer;
    do
    {
        if (state.last_error_code.load() != 0)
            throw Exception(
                ErrorCodes::CANNOT_CONNECT_SERVER,
                "Failed to send messages: error_count={} last_error={}",
                state.error_count.load(),
                natsStatus_GetText(static_cast<natsStatus>(state.last_error_code.load())));

        auto outstanding_msgs = outstandingMessages();
        if (outstanding_msgs == 0)
            break;

        if (timer.elapsedMilliseconds() >= checkpoint_timeout_ms)
            throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Checkpoint timed out, outstanding={}", outstanding_msgs);

        LOG_INFO(logger, "Waiting for {} outstanding during checkpoint", outstanding_msgs);

        if (is_finished.test())
        {
            /// For a final check, flush with timeout
            jsPubOptions pub_opts;
            jsPubOptions_Init(&pub_opts);
            pub_opts.MaxWait = static_cast<int64_t>(flush_timeout_ms);

            natsStatus status = js_PublishAsyncComplete(js_context, &pub_opts);
            if (status != NATS_OK)
                throw Exception(
                    ErrorCodes::CANNOT_CONNECT_SERVER,
                    "Failed to complete async publishes: {}",
                    natsStatus_GetText(status));

            if (state.last_error_code.load() != 0)
                throw Exception(
                    ErrorCodes::CANNOT_CONNECT_SERVER,
                    "NATS JetStream sink checkpoint failed: error_count={} last_error={}",
                    state.error_count.load(),
                    natsStatus_GetText(static_cast<natsStatus>(state.last_error_code.load())));

            if (outstandingMessages() > 0)
                throw Exception(
                    ErrorCodes::CANNOT_CONNECT_SERVER,
                    "Not all messages were acknowledged: outstanding={} acked={} errors={}",
                    state.outstanding.load(),
                    state.acked.load(),
                    state.error_count.load());

            break;
        }

        sleepForMilliseconds(10);
    } while (true);

    state.reset();

    IProcessor::doCheckpoint(context);
}

void NATSJetStreamSink::State::reset()
{
    outstanding.store(0);
    acked.store(0);
    error_count.store(0);
    last_error_code.store(0);
}

} /// namespace ExternalStream

} /// namespace DB

#endif
