#pragma once

#include <memory>
#include <ranges>
#include <string>
#include <vector>

#include <fmt/format.h>
#include <fmt/ranges.h>

namespace DB::SPLK
{

struct Channel
{
    std::string string() const
    {
        return fmt::format(
            "id={} cloned_from={} host={} source={} sourcetype={} extra={} headers=[] ts={} last_incoming_event_ts={}",
            id,
            cloned_from,
            host,
            source,
            sourcetype,
            extra,
            fmt::join(headers, ", "),
            last_incoming_event_ts);
    }

    uint32_t id{0};
    uint32_t cloned_from{0};
    int64_t ts{0};
    int64_t last_incoming_event_ts{0}; /// wall-clock

    std::string host;
    std::string source;
    std::string sourcetype;
    std::string extra;

    std::vector<std::string> headers;
};

using ChannelPtr = std::shared_ptr<Channel>;
}
