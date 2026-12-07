#include <ExternalProtocols/Syslog/SyslogHandler.h>

#include <Common/logger_useful.h>

namespace DB::Syslog
{

SyslogHandler::SyslogHandler(
    SyslogInputConfigPtr config_,
    ExternalStreamCounterPtr counter_,
    std::shared_ptr<SyslogAccessFilter> access_filter_,
    IngestFunction ingest_func_,
    LoggerPtr logger_)
    : config(std::move(config_))
    , counter(std::move(counter_))
    , access_filter(std::move(access_filter_))
    , ingest(std::move(ingest_func_))
    , parser(config ? config->default_timezone : "Local", config ? config->allow_nonstandard_appname : false)
    , framer(config ? config->max_message_size : SyslogFramer::DEFAULT_MAX_MESSAGE_SIZE)
    , logger(logger_ ? logger_ : getLogger("SyslogHandler"))
{
    chassert(config);
    chassert(counter);
    chassert(static_cast<bool>(ingest));
}

bool SyslogHandler::isIPAllowed(const String & ip) const
{
    if (!access_filter)
        return true;
    return access_filter->isAllowed(ip);
}

bool SyslogHandler::isIPDenied(const String & ip) const
{
    return access_filter && access_filter->isDenied(ip);
}

bool SyslogHandler::tryAcquireConnection(const String & ip)
{
    if (!config || config->max_connections_per_ip == 0)
        return true;

    std::scoped_lock lock(ip_connection_mutex);
    auto & count = ip_connection_counts[ip];
    if (count >= config->max_connections_per_ip)
    {
        LOG_WARNING(logger, "Rejecting connection from {} - per-IP limit reached ({}/{})", ip, count, config->max_connections_per_ip);
        return false;
    }

    ++count;
    return true;
}

void SyslogHandler::releaseConnection(const String & ip)
{
    if (!config || config->max_connections_per_ip == 0)
        return;

    std::scoped_lock lock(ip_connection_mutex);
    auto it = ip_connection_counts.find(ip);
    if (it == ip_connection_counts.end())
        return;

    if (it->second > 0)
        --it->second;

    if (it->second == 0)
        ip_connection_counts.erase(it);
}

void SyslogHandler::handleTCP(ReadBuffer & buffer, const String & source_ip, UInt16 source_port)
{
    while (!buffer.eof())
    {
        FrameResult frame = framer.extractMessage(buffer);
        if (!frame.complete)
            break;

        if (frame.message.empty())
            continue;

        if (config && frame.message.size() > config->max_message_size)
        {
            LOG_WARNING(
                logger,
                "Dropped oversized syslog message: size={} max={} from={}:{}",
                frame.message.size(),
                config->max_message_size,
                source_ip,
                source_port);
            counter->addMessagesDropped(1);
            continue;
        }

        handleMessage(std::move(frame.message), source_ip, source_port, /*is_udp=*/false);
    }
}

void SyslogHandler::handleUDPPacket(std::string_view packet, const String & source_ip, UInt16 source_port)
{
    if (!isIPAllowed(source_ip) || isIPDenied(source_ip))
    {
        LOG_DEBUG(logger, "UDP packet rejected by IP policy from {}:{}", source_ip, source_port);
        return;
    }

    if (config && packet.size() > config->max_message_size)
    {
        LOG_WARNING(
            logger,
            "Dropped oversized UDP packet: size={} max={} from={}:{}",
            packet.size(),
            config->max_message_size,
            source_ip,
            source_port);
        counter->addMessagesDropped(1);
        return;
    }

    if (!config || config->single_msg_per_udp || packet.find('\n') == std::string_view::npos)
    {
        handleMessage(String(packet), source_ip, source_port, /*is_udp=*/true);
        return;
    }

    size_t offset = 0;
    while (offset < packet.size())
    {
        size_t newline = packet.find('\n', offset);
        std::string_view message_view = newline == std::string_view::npos ? packet.substr(offset) : packet.substr(offset, newline - offset);

        if (!message_view.empty())
            handleMessage(String(message_view), source_ip, source_port, /*is_udp=*/true);

        if (newline == std::string_view::npos)
            break;

        offset = newline + 1;
    }
}

void SyslogHandler::handleMessage(String && message, const String & source_ip, UInt16 source_port, bool is_udp)
{
    if (message.empty())
        return;

    ParsedMessage parsed = parser.parse(message, source_ip, source_port);
    ingest(std::move(parsed), source_ip, source_port, is_udp);
}

}
