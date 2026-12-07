#include <ExternalProtocols/Syslog/EventSink.h>

#include <Storages/ExternalStream/Syslog/WildcardMatcher.h>

#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <Interpreters/Context.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>

#include <fmt/format.h>


namespace DB
{

namespace ErrorCodes
{
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int TYPE_MISMATCH;
extern const int UNKNOWN_STREAM;
}

namespace Syslog
{

namespace
{

/// Convert microseconds since epoch to a DateTime64 value at the given scale.
/// DateTime64 stores epoch * 10^scale, so divide microseconds accordingly.
DecimalField<DateTime64> toDateTime64Value(Int64 micros, UInt32 scale)
{
    UInt32 effective_scale = std::min<UInt32>(scale, 6u);
    DecimalUtils::DecimalComponents<DateTime64> components;

    components.whole = micros / 1'000'000;
    components.fractional = micros % 1'000'000;
    if (components.fractional < 0)
        components.fractional *= -1;

    if (effective_scale < 6)
        components.fractional /= DecimalUtils::scaleMultiplier<DateTime64::NativeType>(6 - effective_scale);

    auto value = DecimalUtils::decimalFromComponents<DateTime64>(components, effective_scale);
    return DecimalField(value, effective_scale);
}

}

struct EventSink::BatchedMessage
{
    DB::Syslog::ParsedMessage message;
    String source_ip;
    UInt16 source_port = 0;
    bool is_udp = true;
};

struct EventSink::BufferedBlock
{
    Block block;
    size_t retries = 0;
    std::chrono::steady_clock::time_point first_seen = std::chrono::steady_clock::now();
};

void EventSink::insertStringOrDefault(MutableColumnPtr & column, bool include_value, std::string_view value)
{
    if (!include_value)
    {
        column->insertDefault();
        return;
    }

    column->insertData(value.data(), value.size());
}

EventSink::EventSink(
    DB::Syslog::SyslogInputConfigPtr config_,
    StoragePtr target_storage_,
    ContextMutablePtr global_context_,
    ExternalStreamCounterPtr counter_,
    LoggerPtr logger_)
    : config(std::move(config_))
    , target_storage(std::move(target_storage_))
    , global_context(std::move(global_context_))
    , counter(std::move(counter_))
    , logger(std::move(logger_))
{
    chassert(target_storage);

    target_header = target_storage->getInMemoryMetadataPtr()->getSampleBlock();

    const UInt64 message_capacity = config->max_batch_pending > 0 ? config->max_batch_pending : config->batch_size * 10;
    messages = std::make_unique<ConcurrentBoundedQueue<BatchedMessage>>(static_cast<size_t>(std::max<UInt64>(message_capacity, 1)));

    const UInt64 retry_capacity = std::max<UInt64>(config->buffer_size_limit, 1);
    retry_buffer = std::make_unique<ConcurrentBoundedQueue<BufferedBlock>>(static_cast<size_t>(retry_capacity));
}

EventSink::~EventSink()
{
    shutdown();
}

void EventSink::start()
{
    stop_flag.store(false);
    retry_thread = std::make_unique<ThreadFromGlobalPool>([this] { retryLoop(); });
    flush_thread = std::make_unique<ThreadFromGlobalPool>([this] { batchLoop(); });
}

void EventSink::shutdown()
{
    if (stop_flag.exchange(true))
        return;

    if (messages)
        messages->finish();
    if (retry_buffer)
        retry_buffer->finish();

    if (flush_thread)
        flush_thread->join();
    if (retry_thread)
        retry_thread->join();

    if (retry_buffer)
    {
        BufferedBlock buffered;
        while (retry_buffer->tryPop(buffered, 0))
            tryDirectInsert(buffered.block);
    }
}

void EventSink::ingest(DB::Syslog::ParsedMessage && msg, const String & source_ip, UInt16 source_port, bool is_udp)
{
    counter->addReadBytes(msg.raw.size());
    counter->addMessagesReceived(1);

    if (msg.parseFailed)
        counter->addParseErrors(1);

    BatchedMessage batched;
    batched.message = std::move(msg);
    batched.source_ip = source_ip;
    batched.source_port = source_port;
    batched.is_udp = is_udp;

    if (!messages->tryPush(std::move(batched), /*milliseconds=*/0))
    {
        counter->addMessagesDropped(1);
        LOG_WARNING(
            logger,
            "Syslog message queue full, dropping message from {}:{}. queue_size={} limit={}",
            source_ip,
            source_port,
            messages->size(),
            config->max_batch_pending);
    }
}

void EventSink::batchLoop()
{
    auto flush_timeout = std::chrono::milliseconds(config->batch_timeout_ms);
    const bool use_timeout = flush_timeout.count() > 0;
    auto wait_timeout = use_timeout ? flush_timeout : std::chrono::milliseconds(50);

    while (!stop_flag.load())
    {
        BatchedMessage first;
        if (!messages->tryPop(first, static_cast<UInt64>(wait_timeout.count())))
            continue;

        std::vector<BatchedMessage> batch;
        batch.reserve(config->batch_size);
        batch.push_back(std::move(first));

        BatchedMessage next;
        while (batch.size() < config->batch_size && messages->tryPop(next, /*milliseconds=*/0))
            batch.push_back(std::move(next));

        flushBatch(std::move(batch));
    }

    BatchedMessage remaining;
    while (messages->tryPop(remaining, /*milliseconds=*/0))
    {
        std::vector<BatchedMessage> batch;
        batch.reserve(config->batch_size);
        batch.push_back(std::move(remaining));

        BatchedMessage next;
        while (batch.size() < config->batch_size && messages->tryPop(next, /*milliseconds=*/0))
            batch.push_back(std::move(next));

        flushBatch(std::move(batch));
    }
}

void EventSink::retryLoop()
{
    while (!stop_flag.load())
    {
        counter->setRetryQueueDepth(retry_buffer->size());

        BufferedBlock buffered;
        if (!retry_buffer->tryPop(buffered, config->buffer_backoff_ms))
            continue;

        if (!tryDirectInsert(buffered.block))
        {
            buffered.retries += 1;
            if (buffered.retries > config->max_buffer_retries)
            {
                counter->addMessagesDropped(buffered.block.rows());
                LOG_WARNING(
                    logger,
                    "Dropping syslog message after max_buffer_retries={}, buffered_ms={}",
                    config->max_buffer_retries,
                    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - buffered.first_seen).count());
            }
            else
            {
                UInt64 backoff = std::min<UInt64>(
                    config->buffer_backoff_ms * (1ULL << std::min<size_t>(buffered.retries, 10)), config->buffer_backoff_max_ms);

                std::this_thread::sleep_for(std::chrono::milliseconds(backoff));

                if (!retry_buffer->tryPush(std::move(buffered), /*milliseconds=*/0))
                    counter->addMessagesDropped(buffered.block.rows());
            }
        }
    }
}

void EventSink::flushBatch(std::vector<BatchedMessage> && batch)
{
    if (batch.empty())
        return;

    BufferedBlock buffered;
    buffered.block = buildBlock(batch);

    if (!buffered.block.rows())
        return;

    counter->addBatchFlushes(1);

    if (!tryDirectInsert(buffered.block))
    {
        if (!retry_buffer->tryPush(std::move(buffered), /*milliseconds=*/0))
        {
            counter->addMessagesDropped(buffered.block.rows());
            LOG_WARNING(
                logger,
                "Syslog event buffer full, dropping batch. batch_rows={} buffer_size={} limit={}",
                buffered.block.rows(),
                retry_buffer->size(),
                config->buffer_size_limit);
        }
    }
}

Block EventSink::buildBlock(const std::vector<BatchedMessage> & batch)
{
    if (batch.empty())
        return target_header.cloneEmpty();

    MutableColumns columns = target_header.cloneEmptyColumns();
    auto fields_to_include = getFieldsToInclude();

    for (const auto & batched : batch)
        appendMessageToColumns(columns, batched, fields_to_include);

    return target_header.cloneWithColumns(std::move(columns));
}

void EventSink::appendMessageToColumns(MutableColumns & columns, const BatchedMessage & batched, const std::set<String> & fields_to_include)
{
    const bool parsed_ok = !batched.message.parseFailed;

    for (size_t i = 0; i < target_header.columns(); ++i)
    {
        const auto & col_name = target_header.getByPosition(i).name;
        bool include_value = fields_to_include.empty() || fields_to_include.count(col_name);
        const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(target_header.getByPosition(i).type.get());
        UInt32 dt64_scale = dt64 ? dt64->getScale() : 0;

        if (col_name == "_raw")
            columns[i]->insert(batched.message.raw);
        else if (col_name == "_time")
            columns[i]->insert(toDateTime64Value(batched.message.timestamp, dt64_scale));
        else if (col_name == "host")
            columns[i]->insert(batched.message.host.empty() ? batched.source_ip : batched.message.host);
        else if (col_name == "facility")
            columns[i]->insert((include_value && parsed_ok) ? batched.message.facility : 0);
        else if (col_name == "facilityName")
            insertStringOrDefault(columns[i], include_value && parsed_ok, getFacilityNameView(batched.message.facility));
        else if (col_name == "severity")
            columns[i]->insert((include_value && parsed_ok) ? batched.message.severity : 0);
        else if (col_name == "severityName")
            insertStringOrDefault(columns[i], include_value && parsed_ok, getSeverityNameView(batched.message.severity));
        else if (col_name == "appname")
            columns[i]->insert((include_value && parsed_ok) ? batched.message.appname : String{});
        else if (col_name == "procid")
            columns[i]->insert((include_value && parsed_ok) ? batched.message.procid : String{});
        else if (col_name == "msgid")
            columns[i]->insert((include_value && parsed_ok) ? batched.message.msgid : String{});
        else if (col_name == "message")
            columns[i]->insert((include_value && parsed_ok) ? batched.message.message : String{});
        else if (col_name == "structuredData")
        {
            Map map_field;
            if (include_value && parsed_ok)
            {
                for (const auto & [key, value] : batched.message.structuredData)
                    map_field.push_back(Tuple{key, value});
            }
            columns[i]->insert(map_field);
        }
        else if (col_name == "__srcIpPort")
            columns[i]->insert(fmt::format("{}:{}", batched.is_udp ? "udp" : "tcp", batched.source_port));
        else if (col_name == "__syslogFail")
            columns[i]->insert(static_cast<UInt8>(batched.message.parseFailed));
        else if (col_name == "_tp_time")
            columns[i]->insert(toDateTime64Value(batched.message.timestamp, dt64_scale));
        else
            columns[i]->insertDefault();
    }
}

std::set<String> EventSink::getFieldsToInclude()
{
    std::lock_guard lock(fields_mutex);
    if (!fields_computed)
    {
        static const std::set<String> required_fields = {"_raw", "_time", "host"};
        std::vector<std::string_view> all_fields;
        all_fields.reserve(target_header.columns());
        for (const auto & column : target_header)
            all_fields.push_back(column.name);

        if (config->fields_to_keep.empty() && config->fields_to_drop.empty())
        {
            fields_computed = true;
            return cached_fields_to_include;
        }

        if (!config->fields_to_keep.empty())
        {
            for (const auto & pattern : config->fields_to_keep)
            {
                for (const auto & field : all_fields)
                {
                    if (DB::ExternalStream::wildcardMatch(field, pattern))
                        cached_fields_to_include.insert(String(field));
                }
            }

            cached_fields_to_include.insert(required_fields.begin(), required_fields.end());
        }
        else
        {
            for (const auto & field : all_fields)
                cached_fields_to_include.insert(String(field));
        }

        if (!config->fields_to_drop.empty())
        {
            for (const auto & pattern : config->fields_to_drop)
            {
                std::vector<String> to_remove;
                to_remove.reserve(cached_fields_to_include.size());
                for (const auto & field : cached_fields_to_include)
                {
                    if (DB::ExternalStream::wildcardMatch(field, pattern) && required_fields.find(field) == required_fields.end())
                        to_remove.push_back(field);
                }

                for (const auto & f : to_remove)
                    cached_fields_to_include.erase(f);
            }
        }

        fields_computed = true;
    }

    return cached_fields_to_include;
}

bool EventSink::tryDirectInsert(const Block & block)
{
    try
    {
        auto insert_context = Context::createCopy(global_context);
        insert_context->makeQueryContext();

        auto insert = std::make_unique<ASTInsertQuery>();
        insert->columns = std::make_shared<ASTExpressionList>(',');

        for (size_t i = 0; i < block.columns(); ++i)
            insert->columns->children.push_back(std::make_shared<ASTIdentifier>(block.getByPosition(i).name));

        StorageID target_id{config->target_stream_db, config->target_stream};
        target_id.uuid = target_storage->getStorageID().uuid;
        insert->table_id = target_id;

        InterpreterInsertQuery interpreter(ASTPtr(insert.release()), insert_context);
        BlockIO io = interpreter.execute();

        PushingPipelineExecutor executor(io.pipeline);
        executor.start();
        executor.push(block);
        executor.finish();

        counter->addReadRows(block.rows());
        return true;
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_STREAM || e.code() == ErrorCodes::NO_SUCH_COLUMN_IN_STREAM
            || e.code() == ErrorCodes::TYPE_MISMATCH)
        {
            counter->addReadFailed(block.rows());
            LOG_ERROR(logger, "Dropping syslog message due to fatal insert error: {}", e.displayText());
            return true;
        }

        LOG_DEBUG(logger, "Insert failed, will buffer: {}", e.displayText());
        return false;
    }
    catch (...)
    {
        LOG_DEBUG(logger, "Insert failed with unknown exception, will buffer");
        return false;
    }
}

}

}
