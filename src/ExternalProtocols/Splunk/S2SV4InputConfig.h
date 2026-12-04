#pragma once

#include <memory>
#include <string>
#include <unordered_set>

namespace DB::SPLK
{
struct S2SV4InputConfig
{
    void validate();

    bool drop_control_fields{false};
    bool extract_metrics{false};
    bool use_forwarder_timezone{false};
    uint64_t max_channels{1000};
    int64_t channel_idle_timeout_ms{600000};
    std::string event_breaker;
    int64_t event_breaker_buffer_timeout_ms{2000};
    uint64_t force_break_event_size{4096};
    std::unordered_set<std::string> tokens;

    /// Socket read buffer size
    uint64_t receive_buffer_size{64 * 1024 * 1024};
    uint64_t idle_connection_timeout{3600};

    /// Batching when sending to target stream
    uint64_t batch_size{100};
    int64_t batch_timeout_ms{500};

    std::string target_stream_db;
    std::string target_stream;

    static const std::string DEFAULT_EVENT_BREAKER;
};

using S2SV4InputConfigPtr = std::shared_ptr<S2SV4InputConfig>;

}
