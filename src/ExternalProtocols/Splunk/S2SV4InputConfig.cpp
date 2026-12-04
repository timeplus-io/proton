#include <ExternalProtocols/Splunk/S2SV4InputConfig.h>
#include <Common/Exception.h>

#include <Common/re2.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int UNSUPPORTED;
extern const int INVALID_CONFIG_PARAMETER;
extern const int TCP_PORT_IS_NOT_AVAILABLE;
extern const int NETWORK_ERROR;
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int TYPE_MISMATCH;
}

namespace SPLK
{

const std::string S2SV4InputConfig::DEFAULT_EVENT_BREAKER = R"(\r?\n)";

void S2SV4InputConfig::validate()
{
    if (event_breaker.empty())
        event_breaker = DEFAULT_EVENT_BREAKER;

    re2::RE2 breaker_regex{event_breaker};
    if (!breaker_regex.ok())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER, "Splunk S2S event_breaker=`{}` is an invalid RE2 regular expression", event_breaker);

    if (force_break_event_size == 0)
        force_break_event_size = std::numeric_limits<uint64_t>::max();

    if (event_breaker_buffer_timeout_ms > channel_idle_timeout_ms)
        event_breaker_buffer_timeout_ms = channel_idle_timeout_ms;
}

}

}
