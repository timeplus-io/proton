#pragma once

#include <ExternalProtocols/Splunk/timezone.h>

namespace DB::SPLK
{

/// Throw DB::Exception if there is parse error
std::vector<TimezoneInfo> parseTimezone(const std::string & tz_packet);

}
