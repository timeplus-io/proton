#pragma once

#include <Core/Types.h>

#include <memory>
#include <string>
#include <vector>

namespace DB::Netflow
{

/// Configuration structure for NetFlow input
/// Contains settings for UDP listener, parsing, and batching.
struct NetflowInputConfig final
{
    /// Target stream for ingested data
    String target_stream_db;
    String target_stream;

    /// Transport settings
    String listen_host = "0.0.0.0";
    UInt16 udp_port = 2055;
    UInt64 udp_buffer_size = 4 * 1024 * 1024;

    /// Version support
    bool enable_v5 = true;
    bool enable_v9 = true;
    bool enable_ipfix = true;

    /// Template cache (minutes)
    UInt64 template_cache_minutes = 30;
    /// Maximum number of cached v9/IPFIX templates in total (must be > 0).
    UInt64 template_cache_max_entries = 10000;
    /// Maximum number of cached v9/IPFIX templates per exporter IP (0 = unlimited).
    UInt64 template_cache_max_entries_per_exporter = 1000;

    /// Security - IP allowlist/denylist
    String ip_allowlist_regex = ".*";
    String ip_denylist_regex;

    /// Field filtering
    std::vector<String> fields_to_keep;
    std::vector<String> fields_to_drop;

    /// Raw packet passthrough
    bool emit_raw = false;

    /// Buffer and batching limits
    UInt64 batch_size = 1000;
    UInt64 batch_timeout_ms = 200;
    UInt64 buffer_size_limit = 1000;
    UInt64 max_buffer_retries = 3;
    UInt64 buffer_backoff_ms = 10;
    UInt64 buffer_backoff_max_ms = 1000;
    UInt64 max_message_size = 65535;
    UInt64 max_batch_pending = 10000;

    /// Stats
    UInt64 stats_interval_ms = 60000;
};

using NetflowInputConfigPtr = std::shared_ptr<NetflowInputConfig>;

}
