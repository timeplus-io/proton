#pragma once

#include <Core/Types.h>

#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace re2
{
class RE2;
}

namespace DB::Syslog
{

/// Configuration structure for syslog input
/// Contains all settings needed for UDP/TCP listeners and message processing
struct SyslogInputConfig final
{
    /// Target stream for ingested data
    String target_stream_db;
    String target_stream;

    /// Transport settings
    String listen_host = "0.0.0.0";
    UInt16 udp_port = 0;
    UInt16 tcp_port = 0;

    /// TLS settings (TCP only)
    String tls_cert_file;
    String tls_key_file;
    String tls_ca_cert_file;
    String tls_key_passphrase;
    bool tls_use_system_ca = false;
    bool tls_require_client_auth = false;
    bool tls_validate_client_cert = true;
    String tls_client_common_name_regex = ".*";
    UInt64 tls_handshake_timeout_ms = 10000;
    String tls_min_version;
    String tls_max_version;
    std::optional<int> tls_min_version_value;
    std::optional<int> tls_max_version_value;
    std::shared_ptr<re2::RE2> tls_client_common_name_pattern;

    /// Security - IP allowlist
    String ip_allowlist_regex = ".*";

    /// Parsing settings
    String default_timezone = "Local";
    /// Default to splitting newline-delimited events within a UDP datagram
    bool single_msg_per_udp = false;
    /// Allow hyphens and other non-standard chars in RFC 3164 TAG
    bool allow_nonstandard_appname = false;

    /// Application-level read buffer size for TCP connections (4MB default)
    UInt64 read_buffer_size = 4 * 1024 * 1024;

    /// Security - IP denylist
    String ip_denylist_regex;

    /// Field filtering
    std::vector<String> fields_to_keep;
    std::vector<String> fields_to_drop;

    /// Connection and buffer limits
    UInt64 max_tcp_connections = 1000;
    UInt64 max_connections_per_ip = 100;
    UInt64 tcp_idle_timeout = 3600;
    UInt64 tcp_max_lifespan = 0;
    UInt64 udp_buffer_size = 4 * 1024 * 1024;
    UInt64 buffer_size_limit = 1000;
    UInt64 max_buffer_retries = 3;
    UInt64 buffer_backoff_ms = 10;
    UInt64 buffer_backoff_max_ms = 1000;
    UInt64 max_message_size = 16384;
    UInt64 batch_size = 1000;
    UInt64 batch_timeout_ms = 200;
    UInt64 max_batch_pending = 10000;
};

using SyslogInputConfigPtr = std::shared_ptr<SyslogInputConfig>;

}
