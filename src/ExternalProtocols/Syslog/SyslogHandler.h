#pragma once

#include <ExternalProtocols/Syslog/SyslogFramer.h>
#include <ExternalProtocols/Syslog/SyslogParser.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/Syslog/SyslogAccessFilter.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>

#include <IO/ReadBuffer.h>
#include <base/defines.h>

#include <Poco/Logger.h>

namespace DB::Syslog
{

class SyslogHandler final
{
public:
    using IngestFunction = std::function<void(ParsedMessage &&, const String &, UInt16, bool)>;

    SyslogHandler(
        SyslogInputConfigPtr config_,
        ExternalStreamCounterPtr counter_,
        std::shared_ptr<SyslogAccessFilter> access_filter_,
        IngestFunction ingest_func_,
        LoggerPtr logger_);

    [[nodiscard]] bool isIPAllowed(const String & ip) const;
    [[nodiscard]] bool isIPDenied(const String & ip) const;

    [[nodiscard]] bool tryAcquireConnection(const String & ip);
    void releaseConnection(const String & ip);

    void handleTCP(ReadBuffer & buffer, const String & source_ip, UInt16 source_port);
    void handleUDPPacket(std::string_view packet, const String & source_ip, UInt16 source_port);

private:
    void handleMessage(String && message, const String & source_ip, UInt16 source_port, bool is_udp);

    SyslogInputConfigPtr config;
    ExternalStreamCounterPtr counter;
    std::shared_ptr<SyslogAccessFilter> access_filter;
    IngestFunction ingest;
    SyslogParser parser;
    SyslogFramer framer;

    std::unordered_map<String, size_t> ip_connection_counts TSA_GUARDED_BY(ip_connection_mutex);
    mutable std::mutex ip_connection_mutex;

    LoggerPtr logger;
};

}
