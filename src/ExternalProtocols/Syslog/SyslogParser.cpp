#include <ExternalProtocols/Syslog/SyslogParser.h>

#include <base/ClockUtils.h>
#include <Common/DateLUT.h>

#include <charconv>


namespace DB::Syslog
{

namespace
{

/// Month name to number mapping for RFC 3164 timestamps
Int32 monthNameToNumber(std::string_view month) noexcept
{
    if (month.size() != 3)
        return 0;

    static constexpr std::array<std::pair<std::string_view, Int32>, 12> months = {{
        {"Jan", 1},
        {"Feb", 2},
        {"Mar", 3},
        {"Apr", 4},
        {"May", 5},
        {"Jun", 6},
        {"Jul", 7},
        {"Aug", 8},
        {"Sep", 9},
        {"Oct", 10},
        {"Nov", 11},
        {"Dec", 12},
    }};

    auto it = std::ranges::find_if(months, [month](const auto & p) { return p.first == month; });
    return it != months.end() ? it->second : 0;
}

/// Check if character is a valid PRINTUSASCII (RFC 5424)
constexpr bool isPrintUSASCII(char c) noexcept
{
    return c >= 33 && c <= 126;
}

/// Parse a fixed number of digits from string_view, returns nullopt on failure
std::optional<Int32> parseDigits(std::string_view sv, size_t & pos, size_t digits) noexcept
{
    if (digits == 0 || pos + digits > sv.size())
        return std::nullopt;

    Int32 value = 0;
    const char * begin = sv.data() + pos;
    const char * end = begin + digits;

    if (auto [ptr, ec] = std::from_chars(begin, end, value); ec == std::errc{} && ptr == end)
    {
        pos += digits;
        return value;
    }
    return std::nullopt;
}

/// Parse variable-length digits (1-3) from string_view
std::optional<Int32> parseVariableDigits(std::string_view sv, size_t & pos, size_t max_digits = 3) noexcept
{
    if (pos >= sv.size() || !std::isdigit(static_cast<unsigned char>(sv[pos])))
        return std::nullopt;

    size_t start = pos;
    size_t end = std::min(pos + max_digits, sv.size());

    while (pos < end && std::isdigit(static_cast<unsigned char>(sv[pos])))
        ++pos;

    Int32 value = 0;
    if (auto [ptr, ec] = std::from_chars(sv.data() + start, sv.data() + pos, value); ec == std::errc{})
        return value;

    pos = start; /// Restore on failure
    return std::nullopt;
}

/// Check if a character is allowed in TAG given the hyphen toggle
[[nodiscard]] constexpr bool isTagChar(char c, bool allow_hyphen) noexcept
{
    const auto uc = static_cast<unsigned char>(c);
    return std::isalnum(uc) || c == '_' || (allow_hyphen && c == '-');
}
}

SyslogParser::SyslogParser(const String & default_timezone_, bool allow_nonstandard_appname_)
    : default_timezone(default_timezone_), allow_nonstandard_appname(allow_nonstandard_appname_)
{
}

ParsedMessage SyslogParser::parse(const String & raw_message, const String & source_ip, UInt16 /*source_port*/)
{
    ParsedMessage result;
    result.raw = raw_message;

    /// Try RFC 5424 first, then RFC 3164
    if (tryParseRFC5424(raw_message, result))
        return result;

    if (tryParseRFC3164(raw_message, result))
        return result;

    /// Parse failed - set fallback values
    result.parseFailed = true;
    result.timestamp = UTCMicroseconds::now();
    result.host = source_ip;

    /// Cribl parity: when parsing fails, do not preserve partially-parsed fields.
    result.facility = 0;
    result.severity = 0;
    result.appname.clear();
    result.procid.clear();
    result.msgid.clear();
    result.message.clear();
    result.structuredData.clear();

    return result;
}

bool SyslogParser::tryParseRFC5424(const String & message, ParsedMessage & result)
{
    /// RFC 5424 format:
    /// <PRI>VERSION SP TIMESTAMP SP HOSTNAME SP APP-NAME SP PROCID SP MSGID SP STRUCTURED-DATA [SP MSG]
    /// Example: <34>1 2003-10-11T22:14:15.003Z mymachine.example.com su - ID47 - 'su root' failed

    if (message.empty())
        return false;

    size_t pos = 0;

    /// Parse PRI
    UInt8 facility = 0;
    UInt8 severity = 0;
    if (!parsePRI(message, pos, facility, severity))
        return false;

    result.facility = facility;
    result.severity = severity;

    /// Parse VERSION (must be "1" for RFC 5424)
    if (pos >= message.size() || message[pos] != '1')
        return false;
    ++pos;

    /// Skip SP after VERSION
    if (pos >= message.size() || message[pos] != ' ')
        return false;
    ++pos;

    /// Parse TIMESTAMP
    Int64 timestamp = 0;
    bool has_timezone = false;
    size_t ts_start = pos;
    if (!parseTimestamp5424(message, pos, timestamp))
    {
        /// NILVALUE "-" is allowed
        if (pos < message.size() && message[pos] == '-')
        {
            ++pos;
            timestamp = UTCMicroseconds::now();
        }
        else
        {
            return false;
        }
    }
    else
    {
        /// Check if timestamp had timezone info
        String ts_str = message.substr(ts_start, pos - ts_start);
        has_timezone
            = (ts_str.find('Z') != String::npos || ts_str.find('+') != String::npos
               || (ts_str.find('-') != String::npos && ts_str.rfind('-') > 10));
        timestamp = applyDefaultTimezone(timestamp, has_timezone);
    }
    result.timestamp = timestamp;

    /// Skip SP after TIMESTAMP
    if (pos >= message.size() || message[pos] != ' ')
        return false;
    ++pos;

    /// Parse HOSTNAME
    result.host = readUntilWhitespace(message, pos);
    if (result.host.empty() || result.host == "-")
        result.host.clear();

    /// Skip SP after HOSTNAME
    if (pos >= message.size() || message[pos] != ' ')
        return false;
    ++pos;

    /// Parse APP-NAME
    result.appname = readUntilWhitespace(message, pos);
    if (result.appname == "-")
        result.appname.clear();

    /// Skip SP after APP-NAME
    if (pos >= message.size() || message[pos] != ' ')
        return false;
    ++pos;

    /// Parse PROCID
    result.procid = readUntilWhitespace(message, pos);
    if (result.procid == "-")
        result.procid.clear();

    /// Skip SP after PROCID
    if (pos >= message.size() || message[pos] != ' ')
        return false;
    ++pos;

    /// Parse MSGID
    result.msgid = readUntilWhitespace(message, pos);
    if (result.msgid == "-")
        result.msgid.clear();

    /// Skip SP after MSGID
    if (pos >= message.size() || message[pos] != ' ')
        return false;
    ++pos;

    /// Parse STRUCTURED-DATA
    if (!parseStructuredData(message, pos, result.structuredData))
        return false;

    /// Parse MSG (optional, rest of message after SP)
    if (pos < message.size())
    {
        if (message[pos] == ' ')
            ++pos;
        if (pos < message.size())
            result.message = message.substr(pos);
    }

    return true;
}

bool SyslogParser::tryParseRFC3164(const String & message, ParsedMessage & result)
{
    /// RFC 3164 format:
    /// <PRI>TIMESTAMP HOSTNAME TAG: CONTENT
    /// or <PRI>TIMESTAMP HOSTNAME TAG[pid]: CONTENT
    /// TIMESTAMP format: "Mmm dd hh:mm:ss" or "Mmm  d hh:mm:ss"
    /// Example: <34>Oct 11 22:14:15 mymachine su: 'su root' failed

    if (message.empty())
        return false;

    size_t pos = 0;

    /// Parse PRI
    UInt8 facility = 0;
    UInt8 severity = 0;
    if (!parsePRI(message, pos, facility, severity))
        return false;

    result.facility = facility;
    result.severity = severity;

    /// Parse TIMESTAMP
    Int64 timestamp = 0;
    if (!parseTimestamp3164(message, pos, timestamp))
        return false;

    /// RFC 3164 timestamps don't have timezone, apply default
    timestamp = applyDefaultTimezone(timestamp, false);
    result.timestamp = timestamp;

    /// Skip space after timestamp
    skipWhitespace(message, pos);

    /// Parse HOSTNAME
    result.host = readUntilWhitespace(message, pos);
    if (result.host.empty())
        return false;

    /// Skip space after hostname
    skipWhitespace(message, pos);

    /// Parse TAG (appname[procid]:) and CONTENT
    /// TAG format: alphanumeric characters, optionally followed by [pid]
    /// The TAG ends with a colon or space
    String tag;
    while (pos < message.size() && message[pos] != ':' && message[pos] != ' ' && message[pos] != '[')
    {
        char c = message[pos];
        if (!isTagChar(c, allow_nonstandard_appname))
            break;
        tag += c;
        ++pos;
    }
    result.appname = tag;

    /// Check for [procid]
    if (pos < message.size() && message[pos] == '[')
    {
        ++pos;
        String procid;
        while (pos < message.size() && message[pos] != ']')
        {
            procid += message[pos];
            ++pos;
        }
        if (pos < message.size() && message[pos] == ']')
        {
            ++pos;
            result.procid = procid;
        }
    }

    /// Skip colon and space before content
    if (pos < message.size() && message[pos] == ':')
        ++pos;
    skipWhitespace(message, pos);

    /// Optionally parse procid from start of content:
    /// - [pid] pattern
    /// - leading digits (optionally followed by ':') before the message body
    auto parseProcidFromContent = [&](size_t & content_pos) -> bool {
        if (content_pos >= message.size())
            return false;

        /// [pid] format
        if (message[content_pos] == '[')
        {
            size_t p = content_pos + 1;
            size_t digits_start = p;
            while (p < message.size() && std::isdigit(static_cast<unsigned char>(message[p])))
                ++p;
            if (p > digits_start && p < message.size() && message[p] == ']')
            {
                result.procid = message.substr(digits_start, p - digits_start);
                content_pos = p + 1;
                skipWhitespace(message, content_pos);
                return true;
            }
        }

        /// Plain numeric procid
        if (std::isdigit(static_cast<unsigned char>(message[content_pos])))
        {
            size_t start = content_pos;
            while (content_pos < message.size() && std::isdigit(static_cast<unsigned char>(message[content_pos])))
                ++content_pos;

            size_t end = content_pos;
            if (end > start)
            {
                if (content_pos < message.size() && message[content_pos] == ':')
                    ++content_pos;

                result.procid = message.substr(start, end - start);
                skipWhitespace(message, content_pos);
                return true;
            }
        }

        return false;
    };

    size_t content_pos = pos;
    if (parseProcidFromContent(content_pos) && !result.procid.empty())
        pos = content_pos;

    /// Rest is the message content
    if (pos < message.size())
        result.message = message.substr(pos);

    return true;
}

bool SyslogParser::parsePRI(const String & message, size_t & pos, UInt8 & facility, UInt8 & severity)
{
    /// PRI format: <number>
    std::string_view sv(message);

    if (pos >= sv.size() || sv[pos] != '<')
        return false;
    ++pos;

    /// Read PRI value (1-3 digits) using from_chars
    auto pri_opt = parseVariableDigits(sv, pos, 3);
    if (!pri_opt)
        return false;

    Int32 pri = *pri_opt;

    /// Check closing >
    if (pos >= sv.size() || sv[pos] != '>')
        return false;
    ++pos;

    /// Validate PRI range
    if (!isValidPRI(pri))
        return false;

    facility = facilityFromPRI(pri);
    severity = severityFromPRI(pri);
    return true;
}

bool SyslogParser::parseTimestamp5424(const String & message, size_t & pos, Int64 & timestamp)
{
    /// RFC 5424 TIMESTAMP format (ISO 8601):
    /// FULL-DATE "T" FULL-TIME
    /// FULL-DATE = DATE-FULLYEAR "-" DATE-MONTH "-" DATE-MDAY
    /// FULL-TIME = PARTIAL-TIME TIME-OFFSET
    /// PARTIAL-TIME = TIME-HOUR ":" TIME-MINUTE ":" TIME-SECOND [TIME-SECFRAC]
    /// TIME-OFFSET = "Z" / TIME-NUMOFFSET
    /// Example: 2003-10-11T22:14:15.003Z or 2003-10-11T22:14:15.003+05:30

    std::string_view sv(message);
    size_t start = pos;

    /// Helper to restore position and return false
    auto fail = [&]() {
        pos = start;
        return false;
    };

    /// Helper to check and consume a character
    auto consume = [&](char expected) -> bool {
        if (pos >= sv.size() || sv[pos] != expected)
            return false;
        ++pos;
        return true;
    };

    /// Parse year (4 digits)
    auto year = parseDigits(sv, pos, 4);
    if (!year || !consume('-'))
        return fail();

    /// Parse month (2 digits)
    auto month = parseDigits(sv, pos, 2);
    if (!month || !consume('-'))
        return fail();

    /// Parse day (2 digits)
    auto day = parseDigits(sv, pos, 2);
    if (!day || !consume('T'))
        return fail();

    /// Parse hour (2 digits) and enforce 0-23 bounds
    auto hour = parseDigits(sv, pos, 2);
    if (!hour || *hour < 0 || *hour > 23 || !consume(':'))
        return fail();

    /// Parse minute (2 digits) and enforce 0-59 bounds
    auto minute = parseDigits(sv, pos, 2);
    if (!minute || *minute < 0 || *minute > 59 || !consume(':'))
        return fail();

    /// Parse second (2 digits) and enforce 0-59 bounds
    auto second = parseDigits(sv, pos, 2);
    if (!second || *second < 0 || *second > 59)
        return fail();

    /// Parse optional fractional seconds
    Int64 microseconds = 0;
    if (pos < sv.size() && sv[pos] == '.')
    {
        ++pos;
        Int64 frac = 0;
        Int32 frac_digits = 0;

        while (pos < sv.size() && std::isdigit(static_cast<unsigned char>(sv[pos])) && frac_digits < 6)
        {
            frac = frac * 10 + (sv[pos] - '0');
            ++pos;
            ++frac_digits;
        }

        /// Skip remaining fractional digits beyond microsecond precision
        while (pos < sv.size() && std::isdigit(static_cast<unsigned char>(sv[pos])))
            ++pos;

        /// Normalize to microseconds (pad with zeros if needed)
        while (frac_digits < 6)
        {
            frac *= 10;
            ++frac_digits;
        }
        microseconds = frac;
    }

    /// Parse timezone offset
    Int32 tz_offset_seconds = 0;
    if (pos < sv.size())
    {
        if (sv[pos] == 'Z')
        {
            ++pos;
            /// UTC, no offset
        }
        else if (sv[pos] == '+' || sv[pos] == '-')
        {
            bool negative = (sv[pos] == '-');
            ++pos;

            /// Parse offset hours (2 digits)
            auto tz_hour = parseDigits(sv, pos, 2);
            if (!tz_hour || !consume(':'))
                return fail();

            /// Parse offset minutes (2 digits)
            auto tz_minute = parseDigits(sv, pos, 2);
            if (!tz_minute)
                return fail();

            tz_offset_seconds = (*tz_hour * 3600 + *tz_minute * 60);
            if (negative)
                tz_offset_seconds = -tz_offset_seconds;
        }
    }

    /// Convert to Unix timestamp using timegm (treats input as UTC)
    struct tm tm_time = {};
    tm_time.tm_year = *year - 1900;
    tm_time.tm_mon = *month - 1;
    tm_time.tm_mday = *day;
    tm_time.tm_hour = *hour;
    tm_time.tm_min = *minute;
    tm_time.tm_sec = *second;
    tm_time.tm_isdst = 0;

    time_t unix_time = timegm(&tm_time);
    if (unix_time == -1)
        return fail();

    /// Apply timezone offset (subtract to convert to UTC)
    unix_time -= tz_offset_seconds;

    /// Convert to microseconds
    timestamp = static_cast<Int64>(unix_time) * 1000000 + microseconds;
    return true;
}

bool SyslogParser::parseTimestamp3164(const String & message, size_t & pos, Int64 & timestamp)
{
    /// RFC 3164 TIMESTAMP format: "Mmm dd hh:mm:ss" or "Mmm  d hh:mm:ss"
    /// Example: "Oct 11 22:14:15" or "Oct  5 22:14:15"

    std::string_view sv(message);
    size_t start = pos;

    auto fail = [&]() {
        pos = start;
        return false;
    };

    auto consume = [&](char expected) -> bool {
        if (pos >= sv.size() || sv[pos] != expected)
            return false;
        ++pos;
        return true;
    };

    /// Parse month (3 letters)
    if (pos + 3 > sv.size())
        return false;

    Int32 month = monthNameToNumber(sv.substr(pos, 3));
    if (month == 0)
        return fail();
    pos += 3;

    /// Skip space(s) - RFC 3164 allows "Mmm  d" format
    if (!consume(' '))
        return fail();
    while (pos < sv.size() && sv[pos] == ' ')
        ++pos;

    /// Parse day (1 or 2 digits)
    auto day = parseVariableDigits(sv, pos, 2);
    if (!day || !consume(' '))
        return fail();

    /// Parse hour (2 digits) and enforce 0-23 bounds
    auto hour = parseDigits(sv, pos, 2);
    if (!hour || *hour < 0 || *hour > 23 || !consume(':'))
        return fail();

    /// Parse minute (2 digits) and enforce 0-59 bounds
    auto minute = parseDigits(sv, pos, 2);
    if (!minute || *minute < 0 || *minute > 59 || !consume(':'))
        return fail();

    /// Parse second (2 digits) and enforce 0-59 bounds
    auto second = parseDigits(sv, pos, 2);
    if (!second || *second < 0 || *second > 59)
        return fail();

    /// RFC 3164 doesn't include year, use current year
    auto now = std::chrono::system_clock::now();
    time_t now_time = std::chrono::system_clock::to_time_t(now);
    struct tm now_tm;
    gmtime_r(&now_time, &now_tm);
    Int32 year = now_tm.tm_year + 1900;

    /// Handle year rollover: if the parsed month is in the future, use previous year
    if (month > now_tm.tm_mon + 1 || (month == now_tm.tm_mon + 1 && *day > now_tm.tm_mday))
        --year;

    /// Convert to Unix timestamp using timegm
    struct tm tm_time = {};
    tm_time.tm_year = year - 1900;
    tm_time.tm_mon = month - 1;
    tm_time.tm_mday = *day;
    tm_time.tm_hour = *hour;
    tm_time.tm_min = *minute;
    tm_time.tm_sec = *second;
    tm_time.tm_isdst = 0;

    time_t unix_time = timegm(&tm_time);
    if (unix_time == -1)
        return fail();

    /// Convert to microseconds
    timestamp = static_cast<Int64>(unix_time) * 1000000;
    return true;
}

bool SyslogParser::parseStructuredData(const String & message, size_t & pos, std::map<String, String> & sd)
{
    /// STRUCTURED-DATA = NILVALUE / 1*SD-ELEMENT
    /// NILVALUE = "-"
    /// SD-ELEMENT = "[" SD-ID *(SP SD-PARAM) "]"

    if (pos >= message.size())
        return false;

    /// Check for NILVALUE
    if (message[pos] == '-')
    {
        ++pos;
        return true;
    }

    /// Parse SD-ELEMENTs
    while (pos < message.size() && message[pos] == '[')
    {
        if (!parseSDElement(message, pos, sd))
            return false;
    }

    return true;
}

bool SyslogParser::parseSDElement(const String & message, size_t & pos, std::map<String, String> & sd)
{
    /// SD-ELEMENT = "[" SD-ID *(SP SD-PARAM) "]"
    /// SD-PARAM = PARAM-NAME "=" %d34 PARAM-VALUE %d34

    if (pos >= message.size() || message[pos] != '[')
        return false;
    ++pos;

    /// Parse SD-ID
    String sd_id;
    while (pos < message.size() && message[pos] != ' ' && message[pos] != ']')
    {
        if (!isPrintUSASCII(message[pos]) || message[pos] == '=' || message[pos] == '"')
            return false;
        sd_id += message[pos];
        ++pos;
    }

    if (sd_id.empty())
        return false;

    /// Parse SD-PARAMs
    while (pos < message.size() && message[pos] == ' ')
    {
        ++pos;

        /// Parse PARAM-NAME
        String param_name;
        while (pos < message.size() && message[pos] != '=' && message[pos] != ' ' && message[pos] != ']')
        {
            if (!isPrintUSASCII(message[pos]) || message[pos] == '"')
                return false;
            param_name += message[pos];
            ++pos;
        }

        if (param_name.empty())
            return false;

        /// Parse "="
        if (pos >= message.size() || message[pos] != '=')
            return false;
        ++pos;

        /// Parse quoted PARAM-VALUE
        String param_value;
        if (!readQuotedString(message, pos, param_value))
            return false;

        /// Store with flattened key: "sdid.param"
        sd[sd_id + "." + param_name] = param_value;
    }

    /// Parse closing "]"
    if (pos >= message.size() || message[pos] != ']')
        return false;
    ++pos;

    return true;
}

bool SyslogParser::readQuotedString(const String & message, size_t & pos, String & value)
{
    /// Quoted string: "value" with escape sequences \" \\ \]
    if (pos >= message.size() || message[pos] != '"')
        return false;
    ++pos;

    value.clear();
    while (pos < message.size() && message[pos] != '"')
    {
        if (message[pos] == '\\' && pos + 1 < message.size())
        {
            char next = message[pos + 1];
            if (next == '"' || next == '\\' || next == ']')
            {
                value += next;
                pos += 2;
                continue;
            }
        }
        value += message[pos];
        ++pos;
    }

    if (pos >= message.size() || message[pos] != '"')
        return false;
    ++pos;

    return true;
}

void SyslogParser::skipWhitespace(const String & message, size_t & pos)
{
    std::string_view sv(message);
    while (pos < sv.size() && std::isspace(static_cast<unsigned char>(sv[pos])))
        ++pos;
}

String SyslogParser::readUntilWhitespace(const String & message, size_t & pos)
{
    std::string_view sv(message);
    size_t start = pos;

    while (pos < sv.size() && !std::isspace(static_cast<unsigned char>(sv[pos])))
        ++pos;

    return String(sv.substr(start, pos - start));
}

Int64 SyslogParser::applyDefaultTimezone(Int64 timestamp, bool has_timezone)
{
    if (has_timezone)
        return timestamp;

    /// Apply default timezone offset
    /// If default_timezone is "Local", use system timezone
    /// Otherwise, use the specified timezone
    try
    {
        const auto & lut
            = (default_timezone == "Local" || default_timezone.empty()) ? DateLUT::instance() : DateLUT::instance(default_timezone);

        /// Get the offset for this timestamp
        time_t unix_time = timestamp / 1000000;
        Int64 offset = lut.timezoneOffset(unix_time);

        /// Subtract offset to convert local time to UTC
        return timestamp - offset * 1000000;
    }
    catch (...)
    {
        /// If timezone lookup fails, return timestamp as-is
        return timestamp;
    }
}

}
