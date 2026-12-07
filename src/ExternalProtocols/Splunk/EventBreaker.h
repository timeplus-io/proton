#pragma once

#include <ExternalProtocols/Splunk/Event.h>
#include <ExternalProtocols/Splunk/S2SV4InputConfig.h>

#include <Cluster/Base/Concurrent/BlockingQueue.h>
#include <Common/Logger.h>
#include <Common/ThreadPool.h>

#include <Common/re2.h>

#include <list>
#include <unordered_map>

namespace DB::SPLK
{

class EventBreaker
{
public:
    EventBreaker(
        S2SV4InputConfigPtr config_,
        cluster::BlockingQueuePtr<EventPtr> unbroken_events_q_,
        cluster::BlockingQueuePtr<Events> broken_events_q_,
        LoggerPtr logger_);

    void shutdown();

    ~EventBreaker();

private:
    void breakEvents();
    void doBreakEvents(EventPtr unbroken_event);
    void handleBreakerExpirations();

private:
    S2SV4InputConfigPtr config;
    cluster::BlockingQueuePtr<EventPtr> unbroken_events_q;
    cluster::BlockingQueuePtr<Events> broken_events_q;

    bool avoid_break_line_starts_with_space{false};
    re2::RE2 event_breaker;

    std::atomic_flag is_shutdown;

    struct ChannelTimestamp
    {
        uint32_t channel_id{0};
        /// Last event show-up timestamp
        int64_t ts{0};
    };

    std::list<ChannelTimestamp> ts_sorted_channels;

    struct ChannelEventPosition
    {
        EventPtr unbroken_event;
        std::list<ChannelTimestamp>::iterator position_in_sorted_list;
    };
    std::unordered_map<uint32_t, ChannelEventPosition> channels;

    ThreadPool break_worker;

    LoggerPtr logger;
};

}
