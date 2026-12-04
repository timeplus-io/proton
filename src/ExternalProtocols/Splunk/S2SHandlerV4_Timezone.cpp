#include <ExternalProtocols/Splunk/ReadUtils.h>
#include <ExternalProtocols/Splunk/S2SCommon.h>
#include <ExternalProtocols/Splunk/S2SHandlerV4.h>
#include <ExternalProtocols/Splunk/parseTimezone.h>

#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int UNKNOWN_PACKET_FROM_CLIENT;
}

namespace SPLK
{

/// "### SERIALIZED TIMEZONE FORMAT 1.0"
void S2SHandlerV4::handleTimezone(ReadBuffer & in)
{
    auto length = readLEB128(in);
    checkFieldValueSize(length, forwarder);

    if (!config->use_forwarder_timezone)
    {
        in.ignore(length);
        return;
    }

    std::string tz;
    tz.resize(length);
    in.readStrict(tz.data(), length);

    try
    {
        forwarder_tz = parseTimezone(tz);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT)
            throw e;

        LOG_ERROR(logger, "Failed to parse timezone info from forwarder {}, '{}'", forwarder.string(), tz);
    }

    LOG_DEBUG(logger, "Received timezone='{}' from forwarder {}", tz, forwarder.string());
}

}

}
