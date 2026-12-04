#include <Server/Common.h>
#include <Common/logger_useful.h>

#include <Poco/Net/NetException.h>

namespace DB
{

Poco::Net::SocketAddress makeSocketAddress(const std::string & host, UInt16 port, Poco::Logger * logger)
{
    Poco::Net::SocketAddress socket_address;
    try
    {
        socket_address = Poco::Net::SocketAddress(host, port);
    }
    catch (const Poco::Net::DNSException & e)
    {
        const auto code = e.code();
        if (code == EAI_FAMILY
#if defined(EAI_ADDRFAMILY)
            || code == EAI_ADDRFAMILY
#endif
        )
        {
            LOG_ERROR(
                logger,
                "Cannot resolve listen_host ({}), error {}: {}. "
                "If it is an IPv6 address and your host has disabled IPv6, then consider to "
                "specify IPv4 address to listen in <listen_host> element of configuration "
                "file. Example: <listen_host>0.0.0.0</listen_host>",
                host,
                e.code(),
                e.message());
        }

        throw;
    }
    return socket_address;
}

Poco::Net::SocketAddress socketBindListen(
    Poco::Net::ServerSocket & socket,
    const std::string & host,
    UInt16 port,
    UInt64 listen_backlog,
    bool listen_reuse_port,
    [[maybe_unused]] bool secure,
    Poco::Logger * logger)
{
    auto address = makeSocketAddress(host, port, logger);
#if !defined(POCO_CLICKHOUSE_PATCH) || POCO_VERSION < 0x01090100
    if (secure)
        /// Bug in old (<1.9.1) poco, listen() after bind() with reusePort param will fail because have no implementation in SecureServerSocketImpl
        /// https://github.com/pocoproject/poco/pull/2257
        socket.bind(address, /*reuseAddress=*/true);
    else
#endif
#if POCO_VERSION < 0x01080000
        socket.bind(address, /*reuseAddress=*/true);
#else
    socket.bind(address, /*reuseAddress=*/true, /*reusePort=*/listen_reuse_port);
#endif

    /// If caller requests any available port from the OS, discover it after binding.
    if (port == 0)
    {
        address = socket.address();
        LOG_DEBUG(logger, "Requested any available port (port == 0), actual port is {:d}", address.port());
    }

    socket.listen(static_cast<int>(listen_backlog));

    return address;
}

}
