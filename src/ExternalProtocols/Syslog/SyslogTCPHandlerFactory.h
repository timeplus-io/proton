#pragma once

#include <ExternalProtocols/Syslog/SyslogTCPHandler.h>
#include <Server/IServer.h>
#include <Server/TCPServerConnectionFactory.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>

#include <Common/logger_useful.h>

#include <Poco/Net/NetException.h>
#include <Poco/Net/TCPServerConnection.h>

namespace DB
{

namespace Syslog
{

/// Dummy TCP handler for failed connections
class DummySyslogTCPHandler final : public Poco::Net::TCPServerConnection
{
public:
    using Poco::Net::TCPServerConnection::TCPServerConnection;
    void run() override { }
};

/// Factory for creating SyslogTCPHandler instances
/// Used by Poco::Net::TCPServer to handle incoming connections
class SyslogTCPHandlerFactory final : public TCPServerConnectionFactory
{
public:
    /// \param server Reference to IServer for context and cancellation
    /// \param secure True if TLS is enabled
    /// \param config Syslog input configuration
    /// \param handler Shared Syslog handler used by TCP connections
    SyslogTCPHandlerFactory(IServer & server, bool secure, SyslogInputConfigPtr config, std::shared_ptr<SyslogHandler> handler)
        : server_(server)
        , config_(std::move(config))
        , handler_(std::move(handler))
        , log(getLogger(std::string("SyslogTCP") + (secure ? "S" : "") + "HandlerFactory"))
    {
    }

    /// Create a new connection handler
    /// \param socket The connected socket
    /// \param tcp_server Reference to the TCPServer
    /// \return New handler instance
    std::shared_ptr<Poco::Net::TCPServerConnection>
    createConnection(const Poco::Net::StreamSocket & socket, TCPServer & tcp_server) override
    {
        try
        {
            LOG_TRACE(log, "Syslog TCP connection from: {}", socket.peerAddress().toString());
            return std::make_shared<SyslogTCPHandler>(server_, tcp_server, socket, config_, handler_);
        }
        catch (const Poco::Net::NetException &)
        {
            LOG_TRACE(log, "Syslog TCP connection failed (client disconnected)");
            return std::make_shared<DummySyslogTCPHandler>(socket);
        }
    }

private:
    IServer & server_;
    SyslogInputConfigPtr config_;
    std::shared_ptr<SyslogHandler> handler_;
    LoggerPtr log;
};

}

}
