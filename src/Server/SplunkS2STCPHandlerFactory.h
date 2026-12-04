#pragma once

#include <Server/IServer.h>
#include <Server/SplunkS2STCPHandler.h>
#include <Server/TCPServerConnectionFactory.h>
#include <Common/logger_useful.h>

#include <Poco/Net/NetException.h>
#include <Poco/Net/TCPServerConnection.h>

namespace DB
{

namespace SPLK
{
struct S2SV4InputConfig;

using S2SV4InputConfigPtr = std::shared_ptr<S2SV4InputConfig>;
}

class SplunkS2STCPHandlerFactory final : public TCPServerConnectionFactory
{
private:
    IServer & server;
    SPLK::S2SV4InputConfigPtr config;

    LoggerPtr logger;

    class DummyTCPHandler : public Poco::Net::TCPServerConnection
    {
    public:
        using Poco::Net::TCPServerConnection::TCPServerConnection;
        void run() override { }
    };

public:
    /** parse_proxy_protocol_ - if true, expect and parse the header of PROXY protocol in every connection
      * and set the information about forwarded address accordingly.
      * See https://github.com/wolfeidau/proxyv2/blob/master/docs/proxy-protocol.txt
      */
    SplunkS2STCPHandlerFactory(IServer & server_, bool secure_, SPLK::S2SV4InputConfigPtr config_)
        : server(server_)
        , config(std::move(config_))
        , logger(getLogger(std::string("SplunkS2STCP") + (secure_ ? "S" : "") + "HandlerFactory"))
    {
    }

    std::shared_ptr<Poco::Net::TCPServerConnection>
    createConnection(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server) override
    {
        try
        {
            LOG_TRACE(logger, "Splunk S2S TCP Request. Address: {}", socket.peerAddress().toString());
            return std::make_shared<SplunkS2STCPHandler>(server, tcp_server, socket, config);
        }
        catch (const Poco::Net::NetException &)
        {
            LOG_TRACE(logger, "Splunk S2S TCP Request. Client is not connected (most likely RST packet was sent).");
            return std::make_shared<DummyTCPHandler>(socket);
        }
    }
};

}
