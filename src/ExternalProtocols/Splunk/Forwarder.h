#pragma once

#include <ranges>
#include <string>
#include <unordered_map>

#include <fmt/format.h>
#include <fmt/ranges.h>

namespace DB::SPLK
{

struct Forwarder
{
    std::string string() const
    {
        auto cap_v = capabilities | std::views::transform([](const auto & kv) { return fmt::format("{}={}", kv.first, kv.second); });
        auto info_v = info | std::views::transform([](const auto & kv) { return fmt::format("{}={}", kv.first, kv.second); });

        return fmt::format(
            "signature={} name={} port={} capabilities={} info={}", signature, name, port, fmt::join(cap_v, ";"), fmt::join(info_v, ";"));
    }

    /// Header
    std::string signature;
    std::string name; /// forwarder name
    uint16_t port{0}; /// forwarder TCP port

    std::unordered_map<std::string, std::string> capabilities;
    std::unordered_map<std::string, std::string> info;
};

}
