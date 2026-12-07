#pragma once

#include <ExternalProtocols/Syslog/SyslogTypes.h>


namespace DB::Syslog
{

/// Formats ParsedMessage back to syslog string format for round-trip testing
class SyslogPrinter final
{
public:
    /// Format as RFC 5424
    /// \param msg The parsed message to format
    /// \return RFC 5424 formatted string
    String printRFC5424(const ParsedMessage & msg);

    /// Format as RFC 3164
    /// \param msg The parsed message to format
    /// \return RFC 3164 formatted string
    String printRFC3164(const ParsedMessage & msg);

private:
    String formatTimestamp5424(Int64 timestamp);

    String formatTimestamp3164(Int64 timestamp);

    String formatStructuredData(const std::map<String, String> & sd);

    String escapeSDValue(const String & value);
};

}
