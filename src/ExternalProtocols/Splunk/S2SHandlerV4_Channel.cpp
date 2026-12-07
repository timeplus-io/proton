#include <ExternalProtocols/Splunk/ReadUtils.h>
#include <ExternalProtocols/Splunk/S2SCommon.h>
#include <ExternalProtocols/Splunk/S2SHandlerV4.h>

#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int TOO_MANY_CHANNELS;
extern const int CHANNEL_ID_ALREADY_REGISTER;
extern const int INVALID_CHANNEL_ID;
extern const int UNKNOWN_PACKET_FROM_CLIENT;
}

namespace SPLK
{

void S2SHandlerV4::registerChannel(ReadBuffer & in)
{
    if (channels.size() >= config->max_channels)
        throw Exception(
            ErrorCodes::TOO_MANY_CHANNELS, "Too many outstanding channels={} from forwarder {}", channels.size(), forwarder.string());

    auto channel_id = readLEB128(in);
    if (channel_id < 1)
        throw Exception(ErrorCodes::INVALID_CHANNEL_ID, "Channel id={} is invalid from forwarder {}", channel_id, forwarder.string());

    if (channels.contains(channel_id))
        throw Exception(
            ErrorCodes::CHANNEL_ID_ALREADY_REGISTER, "Channel {} is already registered for forwarder {}", channel_id, forwarder.string());

    auto channel = readChannel(in, channel_id);

    LOG_DEBUG(logger, "Registered new channel {} from forwarder {}", channel->string(), forwarder.string());

    addChannel(channel_id, channel);
}

ChannelPtr S2SHandlerV4::readChannel(ReadBuffer & in, UInt32 channel_id) const
{
    auto channel = std::make_shared<Channel>();
    channel->id = channel_id;
    channel->ts = MonotonicMilliseconds::now();

    std::string meta;

    for (size_t i = 0; i < 4; ++i)
    {
        auto length = readLEB128(in);
        if (length != 0)
        {
            checkFieldNameSize(length, forwarder);
            meta.resize(length - 1);
            in.readStrict(meta.data(), length - 1);
            removeTrailingNullChar(meta);

            if (meta.starts_with(HOST_PREFIX))
                channel->host = meta.substr(HOST_PREFIX.length());
            else if (meta.starts_with(SOURCE_PREFIX))
                channel->source = meta.substr(SOURCE_PREFIX.length());
            else if (meta.starts_with(SOURCETYPE_PREFIX))
                channel->sourcetype = meta.substr(SOURCETYPE_PREFIX.length());
            else
                channel->extra = std::move(meta);
        }
    }

    auto num_headers = readLEB128(in);
    for (uint32_t i = 0; i < num_headers; ++i)
    {
        auto length = readLEB128(in);
        checkFieldNameSize(length, forwarder);
        meta.resize(length);
        in.readStrict(meta.data(), length);
        channel->headers.push_back(meta);
    }

    return channel;
}

void S2SHandlerV4::abandonChannel(ReadBuffer & in)
{
    auto channel_id = readLEB128(in);
    auto iter = channels.find(channel_id);
    if (iter != channels.end())
    {
        ts_sorted_channels.erase(iter->second);
        channels.erase(iter);

        chassert(ts_sorted_channels.size() == channels.size());

        LOG_DEBUG(logger, "Abandoned channel_id={} for forwarder {}", channel_id, forwarder.string());

        /// TODO, fin, ack etc
    }
    else
    {
        LOG_WARNING(logger, "Try to abandon channel_id={} which is not registered for forwarder {}", channel_id, forwarder.string());
    }
}

void S2SHandlerV4::cloneChannel(ReadBuffer & in)
{
    if (channels.size() >= config->max_channels)
        throw Exception(
            ErrorCodes::TOO_MANY_CHANNELS, "Too many outstanding channels={} from forwarder {}", channels.size(), forwarder.string());

    auto source_channel_id = readLEB128(in);
    auto channel_id = readLEB128(in);

    if (channel_id < 1)
        throw Exception(ErrorCodes::INVALID_CHANNEL_ID, "Channel id={} is invalid from forwarder {}", channel_id, forwarder.string());

    if (channels.contains(channel_id))
        throw Exception(
            ErrorCodes::CHANNEL_ID_ALREADY_REGISTER, "Channel {} is already registered for forwarder {}", channel_id, forwarder.string());

    auto channel = readChannel(in, channel_id);
    channel->cloned_from = source_channel_id;

    addChannel(channel_id, channel);

    LOG_DEBUG(
        logger, "Cloned channel {} from source_channel={}  from forwarder {}", channel->string(), source_channel_id, forwarder.string());
}

void S2SHandlerV4::addChannel(uint32_t channel_id, ChannelPtr channel)
{
    chassert(!channels.contains(channel_id));
    ts_sorted_channels.push_back(std::move(channel));
    channels.emplace(channel_id, --ts_sorted_channels.end());
    chassert(ts_sorted_channels.size() == channels.size());
}

}

}
