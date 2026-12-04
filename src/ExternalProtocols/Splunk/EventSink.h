#pragma once

#include <ExternalProtocols/Splunk/Event.h>
#include <ExternalProtocols/Splunk/S2SV4InputConfig.h>

#include <Cluster/Base/Concurrent/BlockingQueue.h>
#include <Core/Block.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>

namespace DB::SPLK
{

class EventSink final
{
public:
    EventSink(SPLK::S2SV4InputConfigPtr config_, cluster::BlockingQueuePtr<Events> broken_events_q_, LoggerPtr logger_);

    ~EventSink();

    void shutdown();

private:
    void sinkEvents();
    void doSinkEvents(SPLK::Events events);
    Block prepareBlock(const SPLK::Events & events) const;

private:
    static constexpr uint32_t raw_idx = 0;
    static constexpr uint32_t index_idx = 1;
    static constexpr uint32_t host_idx = 2;
    static constexpr uint32_t source_idx = 3;
    static constexpr uint32_t sourcetype_idx = 4;
    static constexpr uint32_t fields_idx = 5;
    static constexpr uint32_t time_idx = 6;

    SPLK::S2SV4InputConfigPtr config;
    cluster::BlockingQueuePtr<Events> broken_events_q;
    std::atomic_flag is_shutdown;

    ASTPtr insert_query;
    ContextMutablePtr insert_context;

    Block header;
    std::vector<int> splk_column_positions;

    ThreadPool sink_worker;

    LoggerPtr logger;
};

}
