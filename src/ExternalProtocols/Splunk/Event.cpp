#include <ExternalProtocols/Splunk/Event.h>

#include <rocksdb/convenience.h>

#include <ranges>

#include <fmt/format.h>
#include <fmt/ranges.h>

namespace DB::SPLK
{

std::string MetaFields::string() const
{
    return fmt::format(
        "channel={} flags=0x{:x} broken_event_count={} event_id={} num_fields={} is_broken={} last_event={} breaker_fields=[{}]",
        channel,
        flags,
        broken_event_count,
        broken_event_count,
        num_fields,
        is_broken,
        last_event,
        fmt::join(breaker_fields, ", "));
}

std::unordered_map<std::string, std::string> Event::getCapabilities() const
{
    std::unordered_map<std::string, std::string> capabilities;

    for (const auto & [k, v] : ctrl_fields)
    {
        if (k == "__s2s_capabilities")
        {
            rocksdb::StringToMap(v, &capabilities);
            return capabilities;
        }
    }

    return capabilities;
}

std::unordered_map<std::string, std::string> Event::getForwarderInfo() const
{
    std::unordered_map<std::string, std::string> forwarder_info;

    if (sourcetype != "fwdinfo")
        return forwarder_info;

    std::string_view FORWARDER_INFO_PREFIX = "ForwarderInfo ";
    if (_raw.starts_with(FORWARDER_INFO_PREFIX))
        rocksdb::StringToMap(_raw.substr(FORWARDER_INFO_PREFIX.size()), &forwarder_info);
    else
        rocksdb::StringToMap(_raw, &forwarder_info);

    for (const auto & [k, v] : ctrl_fields)
    {
        if (k != "_done")
            forwarder_info.emplace(k, v);
    }

    return forwarder_info;
}

std::optional<std::string> Event::getS2SToken() const
{
    for (const auto & [k, v] : ctrl_fields)
    {
        if (k == "__s2s_token")
            return v;
    }

    return {};
}

std::string Event::string() const
{
    auto fields_v = fields | std::views::transform([](const auto & kv) {
                        if (kv.second.size() <= 1)
                            return fmt::format("{}={}", kv.first, fmt::join(kv.second, ", "));
                        else
                            return fmt::format("{}=[{}]", kv.first, fmt::join(kv.second, ", "));
                    });

    auto ctrl_fields_v = ctrl_fields | std::views::transform([](const auto & kv) { return kv.string(); });

    return fmt::format(
        "index={} host={} source={} sourcetype={} _raw={} _time={} fields={{{}}}, meta_fields={{{}}} ctrl_fields=[{}]",
        index,
        host,
        source,
        sourcetype,
        _raw,
        _time,
        fmt::join(fields_v, ", "),
        meta_fields.string(),
        fmt::join(ctrl_fields_v, ", "));
}

}
