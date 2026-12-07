#include <ExternalProtocols/Syslog/SyslogPrinter.h>

#include <fmt/format.h>

#include <ctime>
#include <map>
#include <sstream>

namespace DB::Syslog
{

String SyslogPrinter::printRFC5424(const ParsedMessage & msg)
{
    /// RFC 5424 format:
    /// <PRI>VERSION SP TIMESTAMP SP HOSTNAME SP APP-NAME SP PROCID SP MSGID SP STRUCTURED-DATA [SP MSG]

    std::ostringstream oss;

    /// PRI = facility * 8 + severity
    Int32 pri = msg.facility * 8 + msg.severity;
    oss << "<" << pri << ">1 ";

    /// TIMESTAMP
    if (msg.timestamp > 0)
        oss << formatTimestamp5424(msg.timestamp);
    else
        oss << "-";
    oss << " ";

    /// HOSTNAME
    if (!msg.host.empty())
        oss << msg.host;
    else
        oss << "-";
    oss << " ";

    /// APP-NAME
    if (!msg.appname.empty())
        oss << msg.appname;
    else
        oss << "-";
    oss << " ";

    /// PROCID
    if (!msg.procid.empty())
        oss << msg.procid;
    else
        oss << "-";
    oss << " ";

    /// MSGID
    if (!msg.msgid.empty())
        oss << msg.msgid;
    else
        oss << "-";
    oss << " ";

    /// STRUCTURED-DATA
    if (!msg.structuredData.empty())
        oss << formatStructuredData(msg.structuredData);
    else
        oss << "-";

    /// MSG (optional)
    if (!msg.message.empty())
        oss << " " << msg.message;

    return oss.str();
}

String SyslogPrinter::printRFC3164(const ParsedMessage & msg)
{
    /// RFC 3164 format:
    /// <PRI>TIMESTAMP HOSTNAME TAG[PROCID]: CONTENT

    std::ostringstream oss;

    /// PRI = facility * 8 + severity
    Int32 pri = msg.facility * 8 + msg.severity;
    oss << "<" << pri << ">";

    /// TIMESTAMP
    if (msg.timestamp > 0)
        oss << formatTimestamp3164(msg.timestamp);
    oss << " ";

    /// HOSTNAME
    if (!msg.host.empty())
        oss << msg.host;
    oss << " ";

    /// TAG (appname)
    if (!msg.appname.empty())
        oss << msg.appname;

    /// PROCID (optional, in brackets)
    if (!msg.procid.empty())
        oss << "[" << msg.procid << "]";

    /// Colon separator
    oss << ": ";

    /// CONTENT (message)
    oss << msg.message;

    return oss.str();
}

String SyslogPrinter::formatTimestamp5424(Int64 timestamp)
{
    /// Format: YYYY-MM-DDTHH:MM:SS.ffffffZ
    time_t unix_time = timestamp / 1000000;
    Int64 microseconds = timestamp % 1000000;

    struct tm tm_time;
    gmtime_r(&unix_time, &tm_time);

    return fmt::format(
        "{:04d}-{:02d}-{:02d}T{:02d}:{:02d}:{:02d}.{:06d}Z",
        tm_time.tm_year + 1900,
        tm_time.tm_mon + 1,
        tm_time.tm_mday,
        tm_time.tm_hour,
        tm_time.tm_min,
        tm_time.tm_sec,
        microseconds
    );
}

String SyslogPrinter::formatTimestamp3164(Int64 timestamp)
{
    /// Format: Mmm dd HH:MM:SS or Mmm  d HH:MM:SS
    static const char * const month_names[] = {
        "Jan", "Feb", "Mar", "Apr", "May", "Jun",
        "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"
    };

    time_t unix_time = timestamp / 1000000;

    struct tm tm_time;
    gmtime_r(&unix_time, &tm_time);

    /// Day is right-aligned in a 2-character field (space-padded)
    return fmt::format(
        "{} {:2d} {:02d}:{:02d}:{:02d}",
        month_names[tm_time.tm_mon],
        tm_time.tm_mday,
        tm_time.tm_hour,
        tm_time.tm_min,
        tm_time.tm_sec
    );
}

String SyslogPrinter::formatStructuredData(const std::map<String, String> & sd)
{
    /// Reconstruct SD-ELEMENTs from flattened "sdid.param" keys
    /// Group by SD-ID first

    std::map<String, std::map<String, String>> grouped;

    for (const auto & [key, value] : sd)
    {
        /// Find the first dot to split sdid and param
        size_t dot_pos = key.find('.');
        if (dot_pos == String::npos)
            continue;  /// Invalid key format, skip

        String sd_id = key.substr(0, dot_pos);
        String param_name = key.substr(dot_pos + 1);

        grouped[sd_id][param_name] = value;
    }

    /// Build the structured data string
    std::ostringstream oss;

    for (const auto & [sd_id, params] : grouped)
    {
        oss << "[" << sd_id;
        for (const auto & [param_name, param_value] : params)
        {
            oss << " " << param_name << "=\"" << escapeSDValue(param_value) << "\"";
        }
        oss << "]";
    }

    return oss.str();
}

String SyslogPrinter::escapeSDValue(const String & value)
{
    /// Escape \, ", and ] characters
    String result;
    result.reserve(value.size());

    for (char c : value)
    {
        if (c == '\\' || c == '"' || c == ']')
            result += '\\';
        result += c;
    }

    return result;
}

}
