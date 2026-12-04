#pragma once

#include <ExternalProtocols/Splunk/Event.h>
#include <ExternalProtocols/Splunk/Forwarder.h>

namespace DB
{

class ReadBuffer;

namespace SPLK
{

EventPtr readOldPData(ReadBuffer & rb, const Forwarder & forwarder);
}

}
