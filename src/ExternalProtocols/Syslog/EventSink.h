#pragma once

#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>

#include <ExternalProtocols/Syslog/SyslogTypes.h>
#include <Storages/IStorage_fwd.h>

#include <Core/Block.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>


namespace DB::Syslog
{

class EventSink final
{
public:
    EventSink(
        DB::Syslog::SyslogInputConfigPtr config_,
        StoragePtr target_storage_,
        ContextMutablePtr global_context_,
        ExternalStreamCounterPtr counter_,
        LoggerPtr logger_);

    ~EventSink();

    void start();
    void shutdown();

    void ingest(DB::Syslog::ParsedMessage && msg, const String & source_ip, UInt16 source_port, bool is_udp);

    /// Helper for inserting a derived string field or an empty/default value when excluded by fields_to_keep/fields_to_drop.
    static void insertStringOrDefault(MutableColumnPtr & column, bool include_value, std::string_view value);

private:
    struct BatchedMessage;
    struct BufferedBlock;

    void batchLoop();
    void retryLoop();
    void flushBatch(std::vector<BatchedMessage> && batch);

    bool tryDirectInsert(const Block & block);
    Block buildBlock(const std::vector<BatchedMessage> & batch);
    void appendMessageToColumns(MutableColumns & columns, const BatchedMessage & batched, const std::set<String> & fields_to_include);
    std::set<String> getFieldsToInclude();

    DB::Syslog::SyslogInputConfigPtr config;
    StoragePtr target_storage;
    ContextMutablePtr global_context;
    ExternalStreamCounterPtr counter;

    Block target_header;

    std::unique_ptr<ConcurrentBoundedQueue<BatchedMessage>> messages;
    std::unique_ptr<ConcurrentBoundedQueue<BufferedBlock>> retry_buffer;

    std::unique_ptr<ThreadFromGlobalPool> flush_thread;
    std::unique_ptr<ThreadFromGlobalPool> retry_thread;
    std::atomic<bool> stop_flag{false};

    std::set<String> cached_fields_to_include TSA_GUARDED_BY(fields_mutex);
    bool fields_computed TSA_GUARDED_BY(fields_mutex) = false;
    std::mutex fields_mutex;

    LoggerPtr logger;
};

}
