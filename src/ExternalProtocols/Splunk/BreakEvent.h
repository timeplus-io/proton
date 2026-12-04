#pragma once

#include <ExternalProtocols/Splunk/Event.h>

#include <Common/re2.h>

namespace DB::SPLK
{

Events
breakEvents(EventPtr & unbroken_event, bool avoid_break_line_starts_with_space, size_t force_break_event_size, re2::RE2 & event_breaker);

}
