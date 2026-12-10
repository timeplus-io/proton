#pragma once

#include <ExternalProtocols/Netflow/NetflowTypes.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>

#include <Storages/IStorage_fwd.h>

#include <Core/Block.h>
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>
#include <Common/ConcurrentBoundedQueue.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>


namespace DB::Netflow
{

class EventSink final
{
public:
    EventSink(
        NetflowInputConfigPtr config_,
        StoragePtr target_storage_,
        ContextMutablePtr global_context_,
        ExternalStreamCounterPtr counter_,
        LoggerPtr logger_);

    ~EventSink();

    void start();
    void shutdown();

    void ingest(FlowRecord && record);

private:
    struct BatchedRecord;
    struct BufferedBlock;

    void batchLoop();
    void retryLoop();
    void flushBatch(std::vector<BatchedRecord> && batch);

    bool tryDirectInsert(const Block & block);
    Block buildBlock(const std::vector<BatchedRecord> & batch);
    void appendRecordToColumns(MutableColumns & columns, const BatchedRecord & record, const std::set<String> & fields_to_include);
    std::set<String> getFieldsToInclude();

    NetflowInputConfigPtr config;
    StoragePtr target_storage;
    ContextMutablePtr global_context;
    ExternalStreamCounterPtr counter;

    Block target_header;

    std::unique_ptr<ConcurrentBoundedQueue<BatchedRecord>> messages;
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
