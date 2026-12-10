#include <ExternalProtocols/Netflow/NetflowHandler.h>

#include <Common/logger_useful.h>

namespace DB::Netflow
{

NetflowHandler::NetflowHandler(
    NetflowInputConfigPtr config_,
    ExternalStreamCounterPtr counter_,
    std::shared_ptr<NetflowAccessFilter> access_filter_,
    std::shared_ptr<TemplateCache> template_cache_,
    IngestFunction ingest_func_,
    LoggerPtr logger_)
    : config(std::move(config_))
    , counter(std::move(counter_))
    , access_filter(std::move(access_filter_))
    , parser(std::make_unique<NetflowParser>(config, std::move(template_cache_), logger_))
    , ingest(std::move(ingest_func_))
    , logger(logger_ ? logger_ : getLogger("NetflowHandler"))
{
    chassert(config);
    chassert(counter);
    chassert(static_cast<bool>(ingest));
}

void NetflowHandler::handlePacket(const char * data, size_t size, const String & source_ip, UInt16 source_port)
{
    if (access_filter)
    {
        if (access_filter->isDenied(source_ip))
        {
            LOG_DEBUG(logger, "UDP packet rejected by denylist from {}:{}", source_ip, source_port);
            counter->addMessagesDropped(1);
            return;
        }
        if (!access_filter->isAllowed(source_ip))
        {
            LOG_DEBUG(logger, "UDP packet rejected by allowlist from {}:{}", source_ip, source_port);
            counter->addMessagesDropped(1);
            return;
        }
    }

    if (config && size > config->max_message_size)
    {
        LOG_WARNING(
            logger, "Dropped oversized UDP packet: size={} max={} from={}:{}", size, config->max_message_size, source_ip, source_port);
        counter->addMessagesDropped(1);
        return;
    }

    counter->addReadBytes(size);

    auto result = parser->parse(data, size, source_ip, source_port);
    if (result.status == ParseStatus::UnsupportedVersion)
    {
        counter->addMessagesDropped(1);
        return;
    }

    /// Note: MissingTemplate FlowSets are now skipped in the parser,
    /// which continues processing remaining FlowSets in the same packet

    if (result.status == ParseStatus::MalformedPacket)
    {
        counter->addParseErrors(1);
        return;
    }

    for (auto & record : result.records)
        ingest(std::move(record));
}

}
