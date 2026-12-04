#include <ExternalProtocols/Splunk/BreakEvent.h>
#include <ExternalProtocols/Splunk/EventBreaker.h>

#include <base/ClockUtils.h>
#include <Common/logger_useful.h>

namespace CurrentMetrics
{
extern const Metric LocalThread;
extern const Metric LocalThreadActive;
}

namespace DB::SPLK
{

EventBreaker::EventBreaker(
    S2SV4InputConfigPtr config_,
    cluster::BlockingQueuePtr<EventPtr> unbroken_events_q_,
    cluster::BlockingQueuePtr<Events> broken_events_q_,
    LoggerPtr logger_)
    : config(std::move(config_))
    , unbroken_events_q(std::move(unbroken_events_q_))
    , broken_events_q(std::move(broken_events_q_))
    , event_breaker(config->event_breaker)
    , break_worker(CurrentMetrics::LocalThread, CurrentMetrics::LocalThreadActive, 1)
    , logger(std::move(logger_))
{
    if (config->event_breaker == R"(\r?\n)" || config->event_breaker == R"([\r\n]+)" || config->event_breaker == R"([\n\r]+)")
        avoid_break_line_starts_with_space = true;

    break_worker.scheduleOrThrowOnError([this] { breakEvents(); });
}

EventBreaker::~EventBreaker()
{
    shutdown();
}

void EventBreaker::shutdown()
{
    if (is_shutdown.test_and_set())
        return;

    /// handleBreakerExpirations(/*force=*/true);
    break_worker.wait();
}

void EventBreaker::breakEvents()
{
    while (!is_shutdown.test(std::memory_order_relaxed))
    {
        auto maybe_event = unbroken_events_q->take(/*timeout_ms=*/500);
        if (maybe_event)
        {
            auto & event = maybe_event.value();
            if (!event->_raw.empty())
            {
                chassert(!event->meta_fields.is_broken);
                doBreakEvents(std::move(event));
            }
            else if (event->meta_fields.is_broken)
            {
                /// Expired channel
                auto iter = channels.find((*maybe_event)->meta_fields.channel);
                if (iter != channels.end())
                {
                    LOG_INFO(
                        logger,
                        "Removing idle channel id={} channel_idle_timeout_ms={} last_incoming_event_ts={}",
                        event->meta_fields.channel,
                        config->channel_idle_timeout_ms,
                        iter->second.position_in_sorted_list->ts);

                    if (iter->second.unbroken_event)
                    {
                        auto added = broken_events_q->add({std::move(iter->second.unbroken_event)}, /*timeout_ms=*/10'000);
                        if (!added)
                            LOG_ERROR(logger, "Failed to flush events for expired channel={}, broken events queue is full", iter->first);
                    }

                    ts_sorted_channels.erase(iter->second.position_in_sorted_list);
                    channels.erase(iter);
                }
            }
        }

        handleBreakerExpirations();
    }
}

void EventBreaker::doBreakEvents(EventPtr unbroken_event)
{
    chassert(!unbroken_event->meta_fields.is_broken);

    bool new_channel = false;
    auto iter = channels.find(unbroken_event->meta_fields.channel);
    if (iter == channels.end())
    {
        ts_sorted_channels.push_back(ChannelTimestamp{unbroken_event->meta_fields.channel, DB::MonotonicMilliseconds::now()});
        std::tie(iter, std::ignore)
            = channels.emplace(unbroken_event->meta_fields.channel, ChannelEventPosition{nullptr, --ts_sorted_channels.end()});

        new_channel = true;
    }

    if (iter->second.unbroken_event)
        /// There is partial event left over
        /// Concat the current event to it
        iter->second.unbroken_event->_raw += unbroken_event->_raw;
    else
        iter->second.unbroken_event = std::move(unbroken_event);

    if (!new_channel)
    {
        /// Move the channel to the back of the sorted list
        ts_sorted_channels.erase(iter->second.position_in_sorted_list);
        ts_sorted_channels.push_back({iter->second.unbroken_event->meta_fields.channel, DB::MonotonicMilliseconds::now()});
        iter->second.position_in_sorted_list = --ts_sorted_channels.end();
    }

    auto events
        = SPLK::breakEvents(iter->second.unbroken_event, avoid_break_line_starts_with_space, config->force_break_event_size, event_breaker);
    if (!events.empty())
    {
        auto added = broken_events_q->add(std::move(events), /*timeout_ms=*/10'000);
        if (!added)
            LOG_ERROR(logger, "Broken events queue is full");
    }
}

void EventBreaker::handleBreakerExpirations()
{
    /// Check event breaker buffer expiration and flush the last buffered unbroken events
    if (config->event_breaker_buffer_timeout_ms == 0)
        return;

    auto now_ms = MonotonicMilliseconds::now();

    for (const auto & channel_ts : ts_sorted_channels)
    {
        if (now_ms >= channel_ts.ts + config->event_breaker_buffer_timeout_ms)
        {
            if (auto iter = channels.find(channel_ts.channel_id); iter != channels.end())
            {
                if (iter->second.unbroken_event)
                {
                    auto added = broken_events_q->add({std::move(iter->second.unbroken_event)}, /*timeout_ms=*/10'000);
                    if (!added)
                        LOG_ERROR(logger, "Broken events queue is full, failed to flush buffer");

                    LOG_INFO(
                        logger,
                        "Flushing last unbroken event in the buffer for channel id={} because event breaker timeout_ms={} reached",
                        channel_ts.channel_id,
                        config->event_breaker_buffer_timeout_ms);
                }
            }
            else
            {
                LOG_ERROR(logger, "Splunk S2S channel id={} was not found", channel_ts.channel_id);
            }
        }
        else
        {
            break;
        }
    }
}

}
