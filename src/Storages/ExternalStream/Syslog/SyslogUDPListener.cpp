#include <Storages/ExternalStream/Syslog/Syslog.h>
#include <Storages/ExternalStream/Syslog/SyslogUDPListener.h>

#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Poco/Net/IPAddress.h>
#include <Poco/Net/NetException.h>

namespace DB::Syslog
{

SyslogUDPListener::SyslogUDPListener(
    const String & listen_host_, UInt16 port_, SyslogInputConfigPtr config_, std::shared_ptr<SyslogHandler> handler_, LoggerPtr logger_)
    : listen_host(listen_host_)
    , port(port_)
    , config(std::move(config_))
    , handler(std::move(handler_))
    , logger(logger_ ? logger_ : getLogger("SyslogUDPListener"))
{
    chassert(handler);
}

SyslogUDPListener::~SyslogUDPListener()
{
    stop();
}

void SyslogUDPListener::start()
{
    LOG_INFO(logger, "Starting UDP listener on {}:{}", listen_host, port);

    try
    {
        /// Create and bind the UDP socket
        Poco::Net::SocketAddress bind_address(listen_host, port);
        socket = std::make_unique<Poco::Net::DatagramSocket>(bind_address);

        /// Set receive buffer size if configured
        if (config->udp_buffer_size > 0)
        {
            socket->setReceiveBufferSize(static_cast<int>(config->udp_buffer_size));
            LOG_DEBUG(logger, "Set UDP receive buffer size to {}", config->udp_buffer_size);
        }

        /// Set socket to non-blocking with timeout for graceful shutdown
        socket->setReceiveTimeout(Poco::Timespan(1, 0)); /// 1 second timeout

        /// Start the listener thread
        stop_flag.store(false);
        listener_thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });

        LOG_INFO(logger, "UDP listener started on {}:{}", listen_host, port);
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(logger, "Failed to start UDP listener on {}:{}: {}", listen_host, port, e.displayText());
        throw;
    }
}

void SyslogUDPListener::stop()
{
    if (stop_flag.exchange(true))
        return; /// Already stopped

    LOG_INFO(logger, "Stopping UDP listener on {}:{}", listen_host, port);

    /// Send a wakeup packet to unblock receiveFrom() immediately
    /// This avoids waiting for the socket timeout on shutdown
    if (socket)
    {
        try
        {
            Poco::Net::SocketAddress bound_address = socket->address();
            Poco::Net::IPAddress bound_host = bound_address.host();
            Poco::Net::IPAddress wakeup_host = bound_host;

            if (bound_host.isWildcard())
            {
                if (bound_host.family() == Poco::Net::IPAddress::IPv6)
                    wakeup_host = Poco::Net::IPAddress("::1");
                else
                    wakeup_host = Poco::Net::IPAddress("127.0.0.1");
            }

            Poco::Net::DatagramSocket wakeup_socket(bound_host.family());
            const char wakeup_byte = 0;
            wakeup_socket.sendTo(&wakeup_byte, 1, Poco::Net::SocketAddress(wakeup_host, bound_address.port()));
        }
        catch (...)
        {
            /// Ignore errors - fallback to timeout-based shutdown
        }
    }

    /// Wait for listener thread to finish
    if (listener_thread)
    {
        listener_thread->join();
        listener_thread.reset();
    }

    /// Close socket after thread exits
    if (socket)
    {
        try
        {
            socket->close();
        }
        catch (...)
        {
            /// Ignore errors during close
        }
    }

    socket.reset();

    LOG_INFO(logger, "UDP listener stopped on {}:{}", listen_host, port);
}

void SyslogUDPListener::run()
{
    setThreadName("SyslogUDPLstnr");

    LOG_DEBUG(logger, "UDP listener thread started");

    /// Buffer for receiving packets
    /// Max UDP packet size is 65535, but syslog messages are typically smaller
    constexpr size_t buffer_size = 65536;
    std::vector<char> buffer(buffer_size);

    while (!stop_flag.load())
    {
        try
        {
            Poco::Net::SocketAddress sender;
            int received = socket->receiveFrom(buffer.data(), buffer_size, sender);

            if (stop_flag.load())
                break;

            if (received > 0)
            {
                /// Create string_view directly from received data for efficient processing
                std::string_view packet(buffer.data(), static_cast<size_t>(received));
                processPacket(packet, sender);
            }
        }
        catch (const Poco::TimeoutException &)
        {
            /// Timeout is expected - allows checking stop_flag periodically
            continue;
        }
        catch (const Poco::Net::NetException & e)
        {
            if (!stop_flag.load())
                LOG_WARNING(logger, "UDP receive error: {}", e.displayText());

            /// On error, brief sleep before retry
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        catch (const std::exception & e)
        {
            if (!stop_flag.load())
                LOG_WARNING(logger, "UDP listener error: {}", e.what());

            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
    }

    LOG_DEBUG(logger, "UDP listener thread exiting");
}

void SyslogUDPListener::processPacket(std::string_view packet, const Poco::Net::SocketAddress & sender)
{
    /// Extract source IP and port
    String source_ip = sender.host().toString();
    UInt16 source_port = sender.port();

    handler->handleUDPPacket(packet, source_ip, source_port);
}

}
