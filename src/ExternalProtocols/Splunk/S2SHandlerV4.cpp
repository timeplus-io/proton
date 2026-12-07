#include <ExternalProtocols/Splunk/Event.h>
#include <ExternalProtocols/Splunk/S2SCommon.h>
#include <ExternalProtocols/Splunk/S2SHandlerV4.h>
#include <ExternalProtocols/Splunk/opCodes.h>
#include <ExternalProtocols/Splunk/readOldPData.h>

#include <IO/ReadHelpers.h>
#include <IO/ZlibInflatingReadBuffer.h>
#include <base/ClockUtils.h>
#include <Common/logger_useful.h>

#include <Poco/NumberParser.h>

namespace DB
{

namespace ErrorCodes
{
extern const int UNEXPECTED_PACKET_FROM_CLIENT;
extern const int INCORRECT_DATA;
extern const int AUTHENTICATION_FAILED;
extern const int UNSUPPORTED;
}

namespace SPLK
{
namespace
{
const char * SPLK_HEAD_SIG = "--splunk-cooked-mode-v3--";
}

S2SHandlerV4::S2SHandlerV4(
    S2SV4InputConfigPtr config_,
    std::shared_ptr<ReadBuffer> in_,
    std::shared_ptr<WriteBuffer> out_,
    cluster::BlockingQueuePtr<EventPtr> unbroken_events_q_,
    cluster::BlockingQueuePtr<Events> broken_events_q_,
    LoggerPtr logger_)
    : config(std::move(config_))
    , raw_in(std::move(in_))
    , out(std::move(out_))
    , unbroken_events_q(std::move(unbroken_events_q_))
    , broken_events_q(std::move(broken_events_q_))
    , logger(std::move(logger_))
{
}

S2SHandlerV4::~S2SHandlerV4()
{
    flushBufferedEvents(/*force=*/true);
}

void S2SHandlerV4::handle()
{
    handleChannelExpirations();

    if (!raw_in->hasPendingData())
        return;

    auto & in = decompressed_in ? *decompressed_in : *raw_in;

    char ch = '\0';
    in.readStrict(ch);

    auto opcode = static_cast<OpCode>(ch);

    switch (opcode)
    {
        case OpCode::Event:
        {
            bufferEvent(readEvent(in));
            break;
        }
        case OpCode::RegisterChannel:
        {
            registerChannel(in);
            break;
        }
        case OpCode::AbandonChannel:
        {
            abandonChannel(in);
            break;
        }
        case OpCode::CloneChannel:
        {
            cloneChannel(in);
            break;
        }
        case OpCode::Timezone:
        {
            handleTimezone(in);
            break;
        }
        case OpCode::Compressed:
        {
            handleCompressed();
            break;
        }
        default:
        {
            throw Exception(ErrorCodes::UNSUPPORTED, "Unknown Splunk opcode=0x{:x}", std::to_underlying(opcode));
        }
    }
}

void S2SHandlerV4::handshake()
{
    if (forwarder.signature.empty())
        readForwarderHeader(*raw_in);

    if (!forwarder.signature.empty() && forwarder.capabilities.empty())
        readForwarderCapabilities(*raw_in);

    if (!forwarder.capabilities.empty() && forwarder.info.empty())
        readForwarderInfo(*raw_in);
}

/// Header layout: 400 bytes [128 byte signature] [256 bytes hostname] [16 bytes tcp port]
void S2SHandlerV4::readForwarderHeader(ReadBuffer & in)
{
    char sig[257] = {'\0'};
    in.readStrict(sig, 128);
    if (std::memcmp(sig, SPLK_HEAD_SIG, std::strlen(SPLK_HEAD_SIG)) != 0)
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Invalid Splunk header signature={}", sig);

    forwarder.signature = SPLK_HEAD_SIG;

    std::memset(sig, 0, sizeof(sig));
    in.readStrict(sig, 256);

    forwarder.name = sig;

    std::memset(sig, 0, sizeof(sig));
    in.readStrict(sig, 16);
    if (!tryParse(forwarder.port, sig))
        throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Invalid Splunk forwarder port field={}", sig);
}

void S2SHandlerV4::readForwarderCapabilities(ReadBuffer & in)
{
    /// v4 forwarder serializes header and a handshake pData via old s2s protocol
    auto event = readOldPData(in, forwarder);
    forwarder.capabilities = event->getCapabilities();
    if (forwarder.capabilities.empty())
        throw Exception(
            ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Failed to read forwarder capabilities, forwarder hostname={}", forwarder.name);

    if (auto iter = forwarder.capabilities.find("ack"); iter != forwarder.capabilities.end())
        ack = Poco::NumberParser::parseBool(iter->second);

    /// After receiving the forwarders capabilities, we need announce
    /// ours to the forwarder
    sendCapability();
}

void S2SHandlerV4::readForwarderInfo(ReadBuffer & in)
{
    auto event = readOldPData(in, forwarder);

    if (event->sourcetype != "fwdinfo")
        throw Exception(
            ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
            "Failed to read forwarder info got source_type={} from forwarder: {}",
            event->sourcetype,
            forwarder.string());

    forwarder.info = event->getForwarderInfo();

    const auto need_token = !config->tokens.empty();
    if (need_token)
    {
        const auto s2s_token = event->getS2SToken();
        if (!s2s_token || !config->tokens.contains(s2s_token.value()))
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid S2S token, forwarder hostname={}", forwarder.name);
    }

    LOG_INFO(logger, "Handshake done with forwarder: {}", forwarder.string());
}

void S2SHandlerV4::sendCapability() const
{
    const char * ctrl_msg = "__s2s_control_msg";
    /// cap_response=success;cap_flush_key=true;idx_can_send_hb=true;idx_can_recv_token=true;request_certificate=true;v4=true;channel_limit=300;pl=7
    /// pl => protocol level
    const char * cap_msg = config->tokens.empty()
        ? "cap_response=success;cap_flush_key=false;idx_can_send_hb=false;idx_can_recv_token=false;v4=true;channel_limit=300;pl=6"
        : "cap_response=success;cap_flush_key=false;idx_can_send_hb=false;idx_can_recv_token=true;v4=true;channel_limit=300;pl=6";

    auto ctr_packet = serializeKeyValues({std::pair<std::string_view, std::string_view>{ctrl_msg, cap_msg}});
    out->write(ctr_packet.data(), ctr_packet.size());

    /// Send the capabilities out now
    out->sync();
}

void S2SHandlerV4::handleCompressed()
{
    chassert(!decompressed_in);

    /// Switch to zlib stream afterwards
    if (!decompressed_in)
        decompressed_in = std::make_shared<ZlibInflatingReadBuffer>(DB::wrapReadBufferPointer(raw_in), CompressionMethod::Zlib);

    handle();
}

void S2SHandlerV4::flushBufferedEvents(bool force)
{
    auto flush = force
        || (broken_events.events.size() >= config->batch_size
            || (!broken_events.events.empty() && MonotonicMilliseconds::now() >= broken_events.first_event_ts + config->batch_timeout_ms));

    if (flush)
    {
        auto added = broken_events_q->add(std::move(broken_events.events), /*timeout_ms=*/10'000);
        if (!added)
            LOG_ERROR(logger, "Failed to enqueue broken events, queue full");

        broken_events.first_event_ts = 0;
    }
}

void S2SHandlerV4::handleChannelExpirations()
{
    auto now_ms = MonotonicMilliseconds::now();

    /// Check channel expiration and remove expired channels
    if (config->channel_idle_timeout_ms != 0)
    {
        while (!ts_sorted_channels.empty())
        {
            const auto & earliest_channel = ts_sorted_channels.front();
            auto last_ts = earliest_channel->last_incoming_event_ts != 0 ? earliest_channel->last_incoming_event_ts : earliest_channel->ts;

            if (now_ms >= last_ts + config->channel_idle_timeout_ms)
            {
                auto channel_id = earliest_channel->id;

                if (auto iter = channels.find(channel_id); iter != channels.end())
                {
                    LOG_INFO(
                        logger,
                        "Removing idle channel id={} channel_idle_timeout_ms={} last_incoming_event_ts={} registered_ts={} now_ms={}",
                        channel_id,
                        config->channel_idle_timeout_ms,
                        earliest_channel->last_incoming_event_ts,
                        earliest_channel->ts,
                        now_ms);

                    /// Since we have made sure channel_idle_timeout_ms >= event_breaker_buffer_timeout_ms, we don't need
                    /// flush the unbroken events here
                    chassert(iter->second == ts_sorted_channels.begin());
                    channels.erase(iter);
                    ts_sorted_channels.pop_front();

                    /// Propagate the channel remove event to down pipe
                    auto channel_event = std::make_shared<Event>();
                    channel_event->meta_fields.is_broken = true;
                    channel_event->meta_fields.channel = channel_id;
                    auto added = unbroken_events_q->add(channel_event, 10'000);
                    if (!added)
                        LOG_ERROR(logger, "Failed to propagate channel remove event, channel_id={}", channel_id);
                }
                else
                {
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Splunk S2S channel id={} was not found", earliest_channel->id);
                }
            }
            else
            {
                break;
            }
        }
    }
}

}

}
