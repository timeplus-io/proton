#pragma once

#include <ExternalProtocols/Syslog/SyslogHandler.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>
#include <Common/ThreadPool.h>

#include <Poco/Logger.h>
#include <Poco/Net/DatagramSocket.h>
#include <Poco/Net/SocketAddress.h>

#include <string_view>


namespace DB
{

namespace Syslog
{

/// UDP listener for syslog messages.
/// Handles single-message datagrams or newline-delimited batches.
class SyslogUDPListener final
{
public:
    /// Constructor
    /// \param listen_host Host/IP to bind to
    /// \param port UDP port to listen on
    /// \param config Syslog input configuration
    /// \param handler Shared syslog handler for parsing/ingest
    SyslogUDPListener(
        const String & listen_host, UInt16 port, SyslogInputConfigPtr config, std::shared_ptr<SyslogHandler> handler, LoggerPtr logger);

    ~SyslogUDPListener();

    /// Start the UDP listener thread
    void start();

    /// Stop the UDP listener thread
    void stop();

    /// Check if listener is running
    bool isRunning() const { return !stop_flag.load(); }

private:
    void run();

    void processPacket(std::string_view packet, const Poco::Net::SocketAddress & sender);

    String listen_host;
    UInt16 port;
    SyslogInputConfigPtr config;
    std::shared_ptr<SyslogHandler> handler;

    std::unique_ptr<Poco::Net::DatagramSocket> socket;
    std::unique_ptr<ThreadFromGlobalPool> listener_thread;
    std::atomic<bool> stop_flag{false};
    LoggerPtr logger;
};

}

}
