#pragma once

#include <ExternalProtocols/Splunk/KeyValue.h>

#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace DB::SPLK
{

struct MetaFields
{
    std::string string() const;

    uint32_t channel{0};
    uint32_t flags{0};
    uint32_t broken_event_count{0};
    uint32_t event_id{0};
    uint32_t num_fields{0};
    bool is_broken{false};
    bool last_event{false};

    std::vector<std::string> breaker_fields;
};

struct Event
{
    std::unordered_map<std::string, std::string> getCapabilities() const;
    std::unordered_map<std::string, std::string> getForwarderInfo() const;

    std::optional<std::string> getS2SToken() const;
    std::string string() const;

    std::string index;
    std::string host;
    std::string source;
    std::string sourcetype;
    std::string _raw;

    double _time{0.0};

    std::unordered_map<std::string, std::vector<std::string>> fields;
    MetaFields meta_fields;

    /// Ingest latency
    /// _ingLatColor
    /// _ingLatValue
    std::vector<KeyValue> ctrl_fields;
};

using EventPtr = std::shared_ptr<Event>;
using Events = std::vector<EventPtr>;

}
