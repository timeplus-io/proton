#pragma once

#include <ExternalProtocols/Netflow/NetflowTypes.h>
#include <ExternalProtocols/Netflow/TemplateCache.h>
#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>

#include <Common/Logger.h>

#include <span>
#include <vector>

namespace DB::Netflow
{

enum class ParseStatus
{
    Ok,
    UnsupportedVersion,
    MalformedPacket,
    MissingTemplate
};

struct ParseResult
{
    std::vector<FlowRecord> records;
    ParseStatus status = ParseStatus::Ok;
};

class NetflowParser
{
public:
    NetflowParser(NetflowInputConfigPtr config_, std::shared_ptr<TemplateCache> template_cache_, LoggerPtr logger_);

    ParseResult parse(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port);

private:
    ParseResult parseV5(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port);
    ParseResult parseV9(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port);
    ParseResult parseIPFIX(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port);

    static String formatIPv4(UInt32 addr);
    static String formatIPv6(std::span<const UInt8> addr);
    static String formatMAC(const UInt8 * addr);
    static String formatNumber(const UInt8 * data, size_t length);

    NetflowInputConfigPtr config;
    std::shared_ptr<TemplateCache> template_cache;
    LoggerPtr logger;
};

}
