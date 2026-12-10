#pragma once

#include <Core/Types.h>

#include <array>
#include <map>
#include <string>
#include <string_view>

namespace DB::Syslog
{

/// Parsed syslog message structure
/// Supports both RFC 3164 (BSD syslog) and RFC 5424 (modern syslog) formats
struct ParsedMessage
{
    /// Unix timestamp in microseconds
    Int64 timestamp = 0;
    UInt8 facility = 0;
    UInt8 severity = 0;
    bool parseFailed = false;

    /// Hot fields
    String raw;
    String host;
    String message;

    /// Optional fields
    String appname;
    String procid;
    String msgid;
    /// Flattened structured data: keys are "sdid.param" format
    std::map<String, String> structuredData;
};

/// Facility codes as defined in RFC 5424 Section 6.2.1
/// Returns the standard facility name for a given facility code (0-23)
inline std::string_view getFacilityNameView(UInt8 facility)
{
    using namespace std::literals;
    static constexpr std::array<std::string_view, 24> facility_names = {
        "kern"sv, /// 0 - kernel messages
        "user"sv, /// 1 - user-level messages
        "mail"sv, /// 2 - mail system
        "daemon"sv, /// 3 - system daemons
        "auth"sv, /// 4 - security/authorization messages
        "syslog"sv, /// 5 - messages generated internally by syslogd
        "lpr"sv, /// 6 - line printer subsystem
        "news"sv, /// 7 - network news subsystem
        "uucp"sv, /// 8 - UUCP subsystem
        "cron"sv, /// 9 - clock daemon
        "authpriv"sv, /// 10 - security/authorization messages (private)
        "ftp"sv, /// 11 - FTP daemon
        "ntp"sv, /// 12 - NTP subsystem
        "audit"sv, /// 13 - log audit
        "alert"sv, /// 14 - log alert
        "clock"sv, /// 15 - clock daemon (note 2)
        "local0"sv, /// 16 - local use 0
        "local1"sv, /// 17 - local use 1
        "local2"sv, /// 18 - local use 2
        "local3"sv, /// 19 - local use 3
        "local4"sv, /// 20 - local use 4
        "local5"sv, /// 21 - local use 5
        "local6"sv, /// 22 - local use 6
        "local7"sv, /// 23 - local use 7
    };

    if (facility < facility_names.size())
        return facility_names[facility];
    return "unknown"sv;
}

inline String getFacilityName(UInt8 facility)
{
    return String(getFacilityNameView(facility));
}

/// Severity codes as defined in RFC 5424 Section 6.2.1
/// Returns the standard severity name for a given severity code (0-7)
inline std::string_view getSeverityNameView(UInt8 severity)
{
    using namespace std::literals;
    static constexpr std::array<std::string_view, 8> severity_names = {
        "emerg"sv, /// 0 - Emergency: system is unusable
        "alert"sv, /// 1 - Alert: action must be taken immediately
        "crit"sv, /// 2 - Critical: critical conditions
        "err"sv, /// 3 - Error: error conditions
        "warning"sv, /// 4 - Warning: warning conditions
        "notice"sv, /// 5 - Notice: normal but significant condition
        "info"sv, /// 6 - Informational: informational messages
        "debug"sv, /// 7 - Debug: debug-level messages
    };

    if (severity < severity_names.size())
        return severity_names[severity];
    return "unknown"sv;
}

inline String getSeverityName(UInt8 severity)
{
    return String(getSeverityNameView(severity));
}

/// Derive facility from PRI value: facility = PRI / 8
inline UInt8 facilityFromPRI(Int32 pri)
{
    return static_cast<UInt8>(pri / 8);
}

/// Derive severity from PRI value: severity = PRI % 8
inline UInt8 severityFromPRI(Int32 pri)
{
    return static_cast<UInt8>(pri % 8);
}

/// Check if PRI value is valid (0-191)
/// Valid range: facility 0-23 (24 values) * severity 0-7 (8 values) = 192 values
inline bool isValidPRI(Int32 pri)
{
    return pri >= 0 && pri <= 191;
}

}
