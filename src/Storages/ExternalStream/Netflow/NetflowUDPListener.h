#pragma once

#include <ExternalProtocols/Netflow/NetflowHandler.h>
#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>
#include <Common/ThreadPool.h>

#include <Poco/Logger.h>
#include <Poco/Net/DatagramSocket.h>
#include <Poco/Net/SocketAddress.h>


namespace DB::Netflow
{

/// UDP listener for NetFlow packets.
class NetflowUDPListener final
{
public:
    NetflowUDPListener(
        const String & listen_host, UInt16 port, NetflowInputConfigPtr config, std::shared_ptr<NetflowHandler> handler, LoggerPtr logger);

    ~NetflowUDPListener();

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
    NetflowInputConfigPtr config;
    std::shared_ptr<NetflowHandler> handler;

    std::unique_ptr<Poco::Net::DatagramSocket> socket;
    std::unique_ptr<ThreadFromGlobalPool> listener_thread;
    std::atomic<bool> stop_flag{false};
    LoggerPtr logger;
};

}
