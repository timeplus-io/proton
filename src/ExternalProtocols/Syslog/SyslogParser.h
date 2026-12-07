#pragma once

#include <ExternalProtocols/Syslog/SyslogTypes.h>

#include <string>

namespace DB::Syslog
{

/// Syslog message parser supporting RFC 3164 (BSD) and RFC 5424 (modern) formats
class SyslogParser final
{
public:
    /// Constructor with default timezone for timestamps lacking timezone info
    /// \param default_timezone Timezone name (e.g., "UTC", "America/New_York", "Local")
    /// \param allow_nonstandard_appname Allow hyphens and non-standard chars in RFC3164 TAG
    explicit SyslogParser(const String & default_timezone = "Local", bool allow_nonstandard_appname = false);

    /// Parse a syslog message, returns ParsedMessage with parseFailed=true on failure
    /// Tries RFC 5424 format first, then falls back to RFC 3164
    /// \param raw_message The raw syslog message bytes
    /// \param source_ip Source IP address (used as fallback host on parse failure)
    /// \param source_port Source port number
    /// \return ParsedMessage with all extracted fields
    ParsedMessage parse(const String & raw_message, const String & source_ip, UInt16 source_port);

    /// Try to parse as RFC 5424 format
    /// \param message The message to parse
    /// \param result Output ParsedMessage to populate
    /// \return true if successfully parsed as RFC 5424
    bool tryParseRFC5424(const String & message, ParsedMessage & result);

    /// Try to parse as RFC 3164 format
    /// \param message The message to parse
    /// \param result Output ParsedMessage to populate
    /// \return true if successfully parsed as RFC 3164
    bool tryParseRFC3164(const String & message, ParsedMessage & result);

    /// Get the configured default timezone
    const String & getDefaultTimezone() const { return default_timezone; }

private:
    bool parsePRI(const String & message, size_t & pos, UInt8 & facility, UInt8 & severity);

    bool parseTimestamp5424(const String & message, size_t & pos, Int64 & timestamp);

    bool parseTimestamp3164(const String & message, size_t & pos, Int64 & timestamp);

    bool parseStructuredData(const String & message, size_t & pos, std::map<String, String> & sd);

    bool parseSDElement(const String & message, size_t & pos, std::map<String, String> & sd);

    void skipWhitespace(const String & message, size_t & pos);

    String readUntilWhitespace(const String & message, size_t & pos);

    bool readQuotedString(const String & message, size_t & pos, String & value);

    Int64 applyDefaultTimezone(Int64 timestamp, bool has_timezone);

    String default_timezone;
    bool allow_nonstandard_appname;
};

}
