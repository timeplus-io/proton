#pragma once

#include "config.h"

#include <ExternalProtocols/Syslog/SyslogHandler.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>

#include <Common/CurrentMetrics.h>

#include <Poco/Net/TCPServerConnection.h>

#include <memory>


namespace CurrentMetrics
{
extern const Metric SyslogTCPConnection;
}

#if USE_SSL
namespace Poco::Net
{
class SecureStreamSocket;
}
#endif

namespace DB
{

class IServer;
class TCPServer;
class ReadBufferFromPocoSocket;

namespace Syslog
{

/// TCP handler for syslog connections
/// Handles individual TCP connections and delegates parsing/ingestion to SyslogHandler
class SyslogTCPHandler final : public Poco::Net::TCPServerConnection
{
public:
    /// \param server Reference to IServer for context and cancellation
    /// \param tcp_server Reference to TCPServer for connection management
    /// \param socket The connected socket
    /// \param config Syslog input configuration
    /// \param handler Shared syslog handler for parsing and ingestion
    SyslogTCPHandler(
        IServer & server,
        TCPServer & tcp_server,
        const Poco::Net::StreamSocket & socket,
        SyslogInputConfigPtr config,
        std::shared_ptr<SyslogHandler> handler);

    ~SyslogTCPHandler() override;

    void run() override;

private:
    IServer & server;
    TCPServer & tcp_server;
    SyslogInputConfigPtr config;
    std::shared_ptr<SyslogHandler> handler;

    std::shared_ptr<ReadBufferFromPocoSocket> in;
#if USE_SSL
    std::unique_ptr<Poco::Net::SecureStreamSocket> tls_socket;
#endif

    String source_ip;
    UInt16 source_port = 0;

    CurrentMetrics::Increment metric_increment;

    Poco::Logger * log;
};

}

}
