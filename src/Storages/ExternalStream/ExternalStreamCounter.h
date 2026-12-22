#pragma once

#include <base/ClockUtils.h>

#include <atomic>
#include <map>
#include <string>

namespace DB
{

class ExternalStreamCounter
{
public:
    inline int64_t getMetricTime(bool reset = true)
    {
        if (reset)
            return metric_time.exchange(MonotonicMilliseconds::now(), std::memory_order_relaxed);
        else
            return metric_time.load(std::memory_order_relaxed);
    }

    inline uint64_t readBytes(bool reset = true)
    {
        if (reset)
            return read_bytes.exchange(0ull, std::memory_order_relaxed);
        else
            return read_bytes.load(std::memory_order_relaxed);
    }

    inline uint64_t readRows(bool reset = true)
    {
        if (reset)
            return read_rows.exchange(0, std::memory_order_relaxed);
        else
            return read_rows.load(std::memory_order_relaxed);
    }

    inline uint64_t readFailed(bool reset = true)
    {
        if (reset)
            return read_failed.exchange(0, std::memory_order_relaxed);
        else
            return read_failed.load(std::memory_order_relaxed);
    }

    inline uint64_t writtenBytes(bool reset = true)
    {
        if (reset)
            return written_bytes.exchange(0, std::memory_order_relaxed);
        else
            return written_bytes.load(std::memory_order_relaxed);
    }

    inline uint64_t writtenRows(bool reset = true)
    {
        if (reset)
            return written_rows.exchange(0, std::memory_order_relaxed);
        else
            return written_rows.load(std::memory_order_relaxed);
    }

    inline uint64_t writtenFailed(bool reset = true)
    {
        if (reset)
            return written_failed.exchange(0, std::memory_order_relaxed);
        else
            return written_failed.load(std::memory_order_relaxed);
    }

    inline uint64_t messagesReceived(bool reset = true)
    {
        if (reset)
            return messages_received.exchange(0, std::memory_order_relaxed);
        else
            return messages_received.load(std::memory_order_relaxed);
    }

    inline uint64_t messagesDropped(bool reset = true)
    {
        if (reset)
            return messages_dropped.exchange(0, std::memory_order_relaxed);
        else
            return messages_dropped.load(std::memory_order_relaxed);
    }

    inline uint64_t parseErrors(bool reset = true)
    {
        if (reset)
            return parse_errors.exchange(0, std::memory_order_relaxed);
        else
            return parse_errors.load(std::memory_order_relaxed);
    }

    inline uint64_t batchFlushes(bool reset = true)
    {
        if (reset)
            return batch_flushes.exchange(0, std::memory_order_relaxed);
        else
            return batch_flushes.load(std::memory_order_relaxed);
    }

    inline uint64_t retryQueueDepth() const { return retry_queue_depth.load(std::memory_order_relaxed); }

    inline void addReadBytes(uint64_t bytes) { read_bytes += bytes; }
    inline void addReadRows(uint64_t counts) { read_rows += counts; }
    inline void addReadFailed(uint64_t amount) { read_failed += amount; }
    inline void addWrittenBytes(uint64_t bytes) { written_bytes += bytes; }
    inline void addWrittenRows(uint64_t counts) { written_rows += counts; }
    inline void addWrittenFailed(uint64_t amount) { written_failed += amount; }
    inline void addToMessagesBySize(uint64_t counts) { messages_by_size += counts; }
    inline void addToMessagesByRow(uint64_t counts) { messages_by_row += counts; }
    inline void addMessagesReceived(uint64_t n) { messages_received += n; }
    inline void addMessagesDropped(uint64_t n) { messages_dropped += n; }
    inline void addParseErrors(uint64_t n) { parse_errors += n; }
    inline void addBatchFlushes(uint64_t n) { batch_flushes += n; }
    inline void setRetryQueueDepth(uint64_t n) { retry_queue_depth.store(n, std::memory_order_relaxed); }

    inline void setReadBytes(uint64_t bytes) { read_bytes = bytes; }
    inline void setReadRows(uint64_t counts) { read_rows = counts; }
    inline void setReadFailed(uint64_t amount) { read_failed = amount; }
    inline void setWrittenBytes(uint64_t bytes) { written_bytes = bytes; }
    inline void setWrittenRows(uint64_t counts) { written_rows = counts; }
    inline void setWrittenFailed(uint64_t amount) { written_failed = amount; }

    std::map<String, uint64_t> getCounters() const
    {
        return {
            {"ReadBytes", read_bytes.load()},
            {"ReadRows", read_rows.load()},
            {"ReadFailed", read_failed.load()},
            {"WrittenBytes", written_bytes.load()},
            {"WrittenRows", written_rows.load()},
            {"WrittenFailed", written_failed.load()},
            {"MessagesBySize", messages_by_size.load()},
            {"MessagesByRow", messages_by_row.load()},
            {"MessagesReceived", messages_received.load()},
            {"MessagesDropped", messages_dropped.load()},
            {"ParseErrors", parse_errors.load()},
            {"BatchFlushes", batch_flushes.load()},
            {"RetryQueueDepth", retry_queue_depth.load()},
        };
    }

private:
    std::atomic<int64_t> metric_time = MonotonicMilliseconds::now();
    std::atomic<uint64_t> read_bytes{0};
    std::atomic<uint64_t> read_rows{0};
    std::atomic<uint64_t> read_failed{0};
    std::atomic<uint64_t> written_bytes{0};
    std::atomic<uint64_t> written_rows{0};
    std::atomic<uint64_t> written_failed{0};
    /// Number of Kafka messages generated by reaching the `kafka_max_message_size` limit.
    std::atomic<uint64_t> messages_by_size{0};
    /// Number of Kafka messages generated by reaching the per-message row limit
    /// (`max_insert_block_size`, forced to 1 in `one_message_per_row` mode).
    std::atomic<uint64_t> messages_by_row{0};
    std::atomic<uint64_t> messages_received{0};
    std::atomic<uint64_t> messages_dropped{0};
    std::atomic<uint64_t> parse_errors{0};
    std::atomic<uint64_t> batch_flushes{0};
    std::atomic<uint64_t> retry_queue_depth{0};
};

using ExternalStreamCounterPtr = std::shared_ptr<ExternalStreamCounter>;
}
