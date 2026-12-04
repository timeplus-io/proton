#include <ExternalProtocols/Splunk/BreakEvent.h>

#include <cctype>

namespace DB::SPLK
{

Events
breakEvents(EventPtr & unbroken_event, bool avoid_break_line_starts_with_space, size_t force_break_event_size, re2::RE2 & event_breaker)
{
    Events events;

    re2::StringPiece input(unbroken_event->_raw.data(), unbroken_event->_raw.size());
    size_t last_start = 0;

    /// FindAndConsume will advance 'input' by the entire length of the matched delimiter.
    while (re2::RE2::FindAndConsume(&input, event_breaker))
    {
        /// re2 moves input to next starting position beyond the current match automatically
        ///        matched
        ///         |
        ///         ^
        /// [.....][breaker-size][....
        /// ^                    ^
        /// |                    |
        /// start               next start (input.data())

        if (avoid_break_line_starts_with_space)
        {
            if (!input.empty())
            {
                /// If the next character is whitespace (e.g., space, tab),
                /// it is likely a stack trace or continuation line.
                /// We SKIP breaking here and continue looking for the next delimiter
                if (std::isspace(static_cast<unsigned char>(input[0])))
                    continue;
            }
        }

        /// Calculate the absolute end position of the matched event (including delimiter)
        auto end_pos = unbroken_event->_raw.size() - input.size();

        auto broken_event = std::make_shared<Event>(*unbroken_event);
        broken_event->meta_fields.is_broken = true;
        broken_event->_raw = unbroken_event->_raw.substr(last_start, end_pos - last_start);
        events.push_back(std::move(broken_event));

        last_start = end_pos;
    }

    if (last_start < unbroken_event->_raw.size())
    {
        if (unbroken_event->_raw.size() - last_start >= force_break_event_size)
        {
            /// If the remaining data reaches force_break_event_size
            unbroken_event->meta_fields.is_broken = true;
            events.push_back(std::move(unbroken_event));
            unbroken_event = nullptr;
        }
        else
        {
            /// Keep the remaining data around to concat next event to form event
            unbroken_event->_raw = unbroken_event->_raw.substr(last_start);
        }
    }
    else
    {
        unbroken_event = nullptr;
    }

    return events;
}

}
