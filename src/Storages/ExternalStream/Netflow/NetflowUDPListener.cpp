#include <Storages/ExternalStream/Netflow/NetflowUDPListener.h>

#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Poco/Net/NetException.h>


namespace DB::Netflow
{

NetflowUDPListener::NetflowUDPListener(
    const String & listen_host_, UInt16 port_, NetflowInputConfigPtr config_, std::shared_ptr<NetflowHandler> handler_, LoggerPtr logger_)
    : listen_host(listen_host_)
    , port(port_)
    , config(std::move(config_))
    , handler(std::move(handler_))
    , logger(logger_ ? logger_ : getLogger("NetflowUDPListener"))
{
    chassert(handler);
}

NetflowUDPListener::~NetflowUDPListener()
{
    stop();
}

void NetflowUDPListener::start()
{
    LOG_INFO(logger, "Starting UDP listener on {}:{}", listen_host, port);

    try
    {
        Poco::Net::SocketAddress bind_address(listen_host, port);
        socket = std::make_unique<Poco::Net::DatagramSocket>(bind_address);

        if (config && config->udp_buffer_size > 0)
        {
            socket->setReceiveBufferSize(static_cast<int>(config->udp_buffer_size));
            LOG_DEBUG(logger, "Set UDP receive buffer size to {}", config->udp_buffer_size);
        }

        socket->setReceiveTimeout(Poco::Timespan(1, 0));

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

void NetflowUDPListener::stop()
{
    if (stop_flag.exchange(true))
        return;

    LOG_INFO(logger, "Stopping UDP listener on {}:{}", listen_host, port);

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

    if (listener_thread)
    {
        listener_thread->join();
        listener_thread.reset();
    }

    socket.reset();

    LOG_INFO(logger, "UDP listener stopped on {}:{}", listen_host, port);
}

void NetflowUDPListener::run()
{
    setThreadName("NetflowUDPLstn");

    LOG_DEBUG(logger, "UDP listener thread started");

    /// Buffer for receiving packets
    /// Max UDP packet size is 65535
    constexpr size_t buffer_size = 65536;
    std::vector<char> buffer(buffer_size);

    while (!stop_flag.load())
    {
        try
        {
            Poco::Net::SocketAddress sender;
            int received = socket->receiveFrom(buffer.data(), buffer_size, sender);

            if (received > 0)
            {
                /// Process directly in the listener thread like Syslog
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

void NetflowUDPListener::processPacket(std::string_view packet, const Poco::Net::SocketAddress & sender)
{
    String source_ip = sender.host().toString();
    UInt16 source_port = sender.port();

    handler->handlePacket(packet.data(), packet.size(), source_ip, source_port);
}

}
