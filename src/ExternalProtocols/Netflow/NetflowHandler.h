#pragma once

#include <ExternalProtocols/Netflow/NetflowParser.h>
#include <ExternalProtocols/Netflow/NetflowTypes.h>
#include <ExternalProtocols/Netflow/TemplateCache.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/Netflow/NetflowAccessFilter.h>
#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>

#include <Common/Logger.h>

#include <functional>
#include <memory>

namespace DB::Netflow
{

class NetflowHandler final
{
public:
    using IngestFunction = std::function<void(FlowRecord &&)>;

    NetflowHandler(
        NetflowInputConfigPtr config_,
        ExternalStreamCounterPtr counter_,
        std::shared_ptr<NetflowAccessFilter> access_filter_,
        std::shared_ptr<TemplateCache> template_cache_,
        IngestFunction ingest_func_,
        LoggerPtr logger_);

    void handlePacket(const char * data, size_t size, const String & source_ip, UInt16 source_port);

private:
    NetflowInputConfigPtr config;
    ExternalStreamCounterPtr counter;
    std::shared_ptr<NetflowAccessFilter> access_filter;
    std::unique_ptr<NetflowParser> parser;
    IngestFunction ingest;
    LoggerPtr logger;
};

}
