#include <ExternalProtocols/Netflow/EventSink.h>

#include <Storages/ExternalStream/Syslog/WildcardMatcher.h>

#include <Core/DecimalFunctions.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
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

#include <algorithm>
#include <string_view>
#include <thread>

namespace DB
{

namespace ErrorCodes
{
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int TYPE_MISMATCH;
extern const int UNKNOWN_STREAM;
}

namespace Netflow
{

namespace
{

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

const std::set<String> REQUIRED_FIELDS = {"_time", "src_ip", "dst_ip", "src_port", "dst_port", "protocol", "bytes", "packets"};

}

struct EventSink::BatchedRecord
{
    FlowRecord record;
};

struct EventSink::BufferedBlock
{
    Block block;
    size_t retries = 0;
    std::chrono::steady_clock::time_point first_seen = std::chrono::steady_clock::now();
};

EventSink::EventSink(
    NetflowInputConfigPtr config_,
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
    messages = std::make_unique<ConcurrentBoundedQueue<BatchedRecord>>(static_cast<size_t>(std::max<UInt64>(message_capacity, 1)));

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

    /// Always join - finish() unblocks the threads
    if (flush_thread)
        flush_thread->join();
    if (retry_thread)
        retry_thread->join();

    /// Drain remaining retries
    if (retry_buffer)
    {
        BufferedBlock buffered;
        while (retry_buffer->tryPop(buffered, 0))
            tryDirectInsert(buffered.block);
    }
}

void EventSink::ingest(FlowRecord && record)
{
    counter->addMessagesReceived(1);

    if (record.netflow_fail)
        counter->addParseErrors(1);

    BatchedRecord batched;
    batched.record = std::move(record);

    if (!messages->tryPush(std::move(batched), /*milliseconds=*/0))
    {
        counter->addMessagesDropped(1);
        LOG_WARNING(
            logger, "Netflow message queue full, dropping record. queue_size={} limit={}", messages->size(), config->max_batch_pending);
    }
}

void EventSink::batchLoop()
{
    auto flush_timeout = std::chrono::milliseconds(config->batch_timeout_ms);
    const bool use_timeout = flush_timeout.count() > 0;
    auto wait_timeout = use_timeout ? flush_timeout : std::chrono::milliseconds(50);

    while (!stop_flag.load())
    {
        BatchedRecord first;
        if (!messages->tryPop(first, static_cast<UInt64>(wait_timeout.count())))
            continue;

        std::vector<BatchedRecord> batch;
        batch.reserve(config->batch_size);
        batch.push_back(std::move(first));

        BatchedRecord next;
        while (batch.size() < config->batch_size && messages->tryPop(next, /*milliseconds=*/0))
            batch.push_back(std::move(next));

        flushBatch(std::move(batch));
    }

    BatchedRecord remaining;
    while (messages->tryPop(remaining, /*milliseconds=*/0))
    {
        std::vector<BatchedRecord> batch;
        batch.reserve(config->batch_size);
        batch.push_back(std::move(remaining));

        BatchedRecord next;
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
                    "Dropping netflow records after max_buffer_retries={}, buffered_ms={}",
                    config->max_buffer_retries,
                    std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - buffered.first_seen).count());
            }
            else
            {
                UInt64 backoff = std::min<UInt64>(
                    config->buffer_backoff_ms * (1ULL << std::min<size_t>(buffered.retries, 10)), config->buffer_backoff_max_ms);

                std::this_thread::sleep_for(std::chrono::milliseconds(backoff));

                size_t rows = buffered.block.rows();
                if (!retry_buffer->tryPush(std::move(buffered), /*milliseconds=*/0))
                    counter->addMessagesDropped(rows);
            }
        }
    }
}

void EventSink::flushBatch(std::vector<BatchedRecord> && batch)
{
    if (batch.empty())
        return;

    /// Filter out flows missing core fields (per cisco_netflow.md)
    /// Core required fields: src_ip, dst_ip, protocol
    size_t original_size = batch.size();
    std::erase_if(batch, [](const BatchedRecord & b) { return !b.record.src_ip || !b.record.dst_ip || !b.record.protocol; });
    size_t dropped = original_size - batch.size();
    if (dropped > 0)
        counter->addMessagesDropped(dropped);

    if (batch.empty())
        return;

    BufferedBlock buffered;
    buffered.block = buildBlock(batch);

    if (!buffered.block.rows())
        return;

    counter->addBatchFlushes(1);

    if (!tryDirectInsert(buffered.block))
    {
        size_t rows = buffered.block.rows();
        if (!retry_buffer->tryPush(std::move(buffered), /*milliseconds=*/0))
        {
            counter->addMessagesDropped(rows);
            LOG_WARNING(logger, "Retry buffer full, dropping netflow batch. size={}", rows);
        }
    }
}

Block EventSink::buildBlock(const std::vector<BatchedRecord> & batch)
{
    auto columns = target_header.cloneEmptyColumns();
    auto fields_to_include = getFieldsToInclude();

    for (const auto & record : batch)
        appendRecordToColumns(columns, record, fields_to_include);

    Block block;
    for (size_t i = 0; i < target_header.columns(); ++i)
        block.insert({std::move(columns[i]), target_header.getByPosition(i).type, target_header.getByPosition(i).name});

    return block;
}

void EventSink::appendRecordToColumns(MutableColumns & columns, const BatchedRecord & batched, const std::set<String> & fields_to_include)
{
    const auto & record = batched.record;

    for (size_t i = 0; i < target_header.columns(); ++i)
    {
        const auto & col = target_header.getByPosition(i);
        const auto & col_name = col.name;
        bool include_value = fields_to_include.empty() || fields_to_include.contains(col_name);

        if (!include_value)
        {
            columns[i]->insertDefault();
            continue;
        }

        if (col_name == "_time")
        {
            const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(col.type.get());
            columns[i]->insert(toDateTime64Value(record.time_us, dt64 ? dt64->getScale() : 3));
        }
        else if (col_name == "start_time")
        {
            if (record.start_time_us)
            {
                const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(col.type.get());
                columns[i]->insert(toDateTime64Value(*record.start_time_us, dt64 ? dt64->getScale() : 3));
            }
            else
            {
                columns[i]->insertDefault();
            }
        }
        else if (col_name == "end_time")
        {
            if (record.end_time_us)
            {
                const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(col.type.get());
                columns[i]->insert(toDateTime64Value(*record.end_time_us, dt64 ? dt64->getScale() : 3));
            }
            else
            {
                columns[i]->insertDefault();
            }
        }
        else if (col_name == "duration_ms")
        {
            columns[i]->insert(record.duration_ms);
        }
        else if (col_name == "src_ip")
        {
            if (record.src_ip)
                columns[i]->insertData(record.src_ip->data(), record.src_ip->size());
            else
                columns[i]->insertDefault();
        }
        else if (col_name == "dst_ip")
        {
            if (record.dst_ip)
                columns[i]->insertData(record.dst_ip->data(), record.dst_ip->size());
            else
                columns[i]->insertDefault();
        }
        else if (col_name == "src_port")
        {
            columns[i]->insert(record.src_port.value_or(0));
        }
        else if (col_name == "dst_port")
        {
            columns[i]->insert(record.dst_port.value_or(0));
        }
        else if (col_name == "protocol")
        {
            columns[i]->insert(record.protocol.value_or(0));
        }
        else if (col_name == "ip_version")
        {
            columns[i]->insert(record.ip_version.value_or(0));
        }
        else if (col_name == "bytes")
        {
            columns[i]->insert(record.bytes.value_or(0));
        }
        else if (col_name == "packets")
        {
            columns[i]->insert(record.packets.value_or(0));
        }
        else if (col_name == "tcp_flags")
        {
            columns[i]->insert(record.tcp_flags.value_or(0));
        }
        else if (col_name == "src_vlan")
        {
            columns[i]->insert(record.src_vlan.value_or(0));
        }
        else if (col_name == "dst_vlan")
        {
            columns[i]->insert(record.dst_vlan.value_or(0));
        }
        else if (col_name == "tos")
        {
            columns[i]->insert(record.tos.value_or(0));
        }
        else if (col_name == "src_as")
        {
            columns[i]->insert(record.src_as.value_or(0));
        }
        else if (col_name == "dst_as")
        {
            columns[i]->insert(record.dst_as.value_or(0));
        }
        else if (col_name == "next_hop")
        {
            if (record.next_hop)
                columns[i]->insertData(record.next_hop->data(), record.next_hop->size());
            else
                columns[i]->insertDefault();
        }
        else if (col_name == "input_if_index")
        {
            columns[i]->insert(record.input_if_index.value_or(0));
        }
        else if (col_name == "output_if_index")
        {
            columns[i]->insert(record.output_if_index.value_or(0));
        }
        else if (col_name == "fields")
        {
            Map map_field;
            for (const auto & [key, value] : record.fields)
                map_field.push_back(Tuple{key, value});
            columns[i]->insert(map_field);
        }
        else if (col_name == "version")
        {
            columns[i]->insert(record.version);
        }
        else if (col_name == "__netflowFail")
        {
            columns[i]->insert(static_cast<UInt8>(record.netflow_fail));
        }
        else if (col_name == "__srcIpPort")
        {
            columns[i]->insertData(record.src_ip_port.data(), record.src_ip_port.size());
        }
        else if (col_name == "__netflowRaw")
        {
            if (record.netflow_raw)
                columns[i]->insertData(record.netflow_raw->data(), record.netflow_raw->size());
            else
                columns[i]->insertDefault();
        }
        else if (col_name == "_tp_time")
        {
            const auto * dt64 = typeid_cast<const DataTypeDateTime64 *>(col.type.get());
            columns[i]->insert(toDateTime64Value(record.time_us, dt64 ? dt64->getScale() : 3));
        }
        else
        {
            columns[i]->insertDefault();
        }
    }
}

std::set<String> EventSink::getFieldsToInclude()
{
    std::lock_guard lock(fields_mutex);
    if (!fields_computed)
    {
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

            cached_fields_to_include.insert(REQUIRED_FIELDS.begin(), REQUIRED_FIELDS.end());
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
                for (const auto & field : cached_fields_to_include)
                {
                    if (DB::ExternalStream::wildcardMatch(field, pattern) && REQUIRED_FIELDS.find(field) == REQUIRED_FIELDS.end())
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
            LOG_ERROR(logger, "Dropping netflow records due to fatal insert error: {}", e.displayText());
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
