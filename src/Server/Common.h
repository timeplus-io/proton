#pragma once

#include <base/types.h>
#include <Poco/Net/ServerSocket.h>
#include <Common/Logger.h>

namespace DB
{

Poco::Net::SocketAddress makeSocketAddress(const std::string & host, UInt16 port, Poco::Logger * logger);

Poco::Net::SocketAddress socketBindListen(
    Poco::Net::ServerSocket & socket,
    const std::string & host,
    UInt16 port,
    UInt64 listen_backlog,
    bool listen_reuse_port,
    bool secure,
    Poco::Logger * logger);

}
