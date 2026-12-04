#pragma once

#include <Server/IServer.h>
#include <Common/CurrentMetrics.h>
#include <Common/Logger.h>

#include "config.h"

#include <Poco/Net/TCPServerConnection.h>

namespace CurrentMetrics
{
extern const Metric SplunkS2SConnection;
}

namespace DB
{

namespace SPLK
{
struct S2SV4InputConfig;
using S2SV4InputConfigPtr = std::shared_ptr<S2SV4InputConfig>;
}

class ReadBufferFromPocoSocket;
class Session;
class TCPServer;
class WriteBuffer;

/// Splunk S2S wire protocol implementation.
class SplunkS2STCPHandler final : public Poco::Net::TCPServerConnection

{
public:
    SplunkS2STCPHandler(
        IServer & server_, TCPServer & tcp_server_, const Poco::Net::StreamSocket & socket_, SPLK::S2SV4InputConfigPtr config_);

    ~SplunkS2STCPHandler() override;

    void run() override;

private:
    IServer & server;
    TCPServer & tcp_server;
    SPLK::S2SV4InputConfigPtr config;

    std::shared_ptr<Session> session;

    std::shared_ptr<ReadBufferFromPocoSocket> in;
    std::shared_ptr<WriteBuffer> out;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::SplunkS2SConnection};

    LoggerPtr logger = getLogger("SplunkS2STCPHandler");
};

}
