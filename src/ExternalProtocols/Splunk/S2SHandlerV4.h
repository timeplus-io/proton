#pragma once

#include <ExternalProtocols/Splunk/Channel.h>
#include <ExternalProtocols/Splunk/Event.h>
#include <ExternalProtocols/Splunk/Forwarder.h>
#include <ExternalProtocols/Splunk/MetricMetaEvent.h>
#include <ExternalProtocols/Splunk/S2SV4InputConfig.h>
#include <ExternalProtocols/Splunk/timezone.h>

#include <Cluster/Base/Concurrent/BlockingQueue.h>
#include <IO/ReadBuffer.h>
#include <IO/WriteBuffer.h>
#include <Common/Logger.h>

#include <list>

namespace DB::SPLK
{

/// Server side handler for Splunk-to-Splunk protocol version 4
class S2SHandlerV4
{
public:
    S2SHandlerV4(
        S2SV4InputConfigPtr config_,
        std::shared_ptr<ReadBuffer> in_,
        std::shared_ptr<WriteBuffer> out_,
        cluster::BlockingQueuePtr<EventPtr> unbroken_events_q_,
        cluster::BlockingQueuePtr<Events> broken_events_q_,
        LoggerPtr logger_);

    ~S2SHandlerV4();

    void handshake();

    /// Handle the protocol state machine until shutdown
    void handle();

    const Forwarder & getForwarder() const noexcept { return forwarder; }

private:
    void readForwarderHeader(ReadBuffer & in);
    void readForwarderCapabilities(ReadBuffer & in);
    void readForwarderInfo(ReadBuffer & in);
    void sendCapability() const;

    EventPtr readEvent(ReadBuffer & in) const;
    void bufferEvent(EventPtr event);

    void registerChannel(ReadBuffer & in);
    void addChannel(uint32_t channel_id, ChannelPtr channel);
    void abandonChannel(ReadBuffer & in);
    void cloneChannel(ReadBuffer & in);
    void handleTimezone(ReadBuffer & in);
    void handleCompressed();

    void handleChannelExpirations();

    void flushBufferedEvents(bool force);

    ChannelPtr readChannel(ReadBuffer & in, UInt32 channel_id) const;

    void parseMetrics(
        ReadBuffer & in, const std::vector<MetricMetaEvent> & metric_meta_events, const EventPtr & event, bool read_sequentially) const;
    void parseMetricsSequentially(
        ReadBuffer & in,
        const std::vector<MetricMetaEvent> & metric_meta_events,
        UInt32 doubles_payload_length,
        const EventPtr & event) const;
    static void addMetric(const MetricMetaEvent & metric_meta_event, double metric, const EventPtr & event);

private:
    S2SV4InputConfigPtr config;
    std::shared_ptr<ReadBuffer> raw_in;
    std::shared_ptr<ReadBuffer> decompressed_in;
    std::shared_ptr<WriteBuffer> out;

    cluster::BlockingQueuePtr<EventPtr> unbroken_events_q;
    cluster::BlockingQueuePtr<Events> broken_events_q;

    Forwarder forwarder;
    bool ack{false};
    std::string token;

    std::list<ChannelPtr> ts_sorted_channels;
    std::unordered_map<uint32_t, std::list<ChannelPtr>::iterator> channels;

    std::vector<TimezoneInfo> forwarder_tz;

    struct EventBuffer
    {
        size_t size() const noexcept { return events.size(); }

        Events events;
        int64_t first_event_ts{0};
    };
    EventBuffer broken_events;

    LoggerPtr logger;
};

}
