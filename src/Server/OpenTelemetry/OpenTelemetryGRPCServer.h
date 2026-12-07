#pragma once

#include "config.h"

#if USE_GRPC

#include <Interpreters/StorageID.h>
#include <Server/IGRPCServer.h>
#include <Server/OpenTelemetry/Common.h>

#include <Poco/Net/SocketAddress.h>

#include <optional>


namespace grpc
{
class Server;
class ServerCredentials;
}

namespace DB
{

class IServer;

class OpenTelemetryGRPCServer final : public IGRPCServer
{
public:
    OpenTelemetryGRPCServer(
        IServer & iserver_,
        const Poco::Net::SocketAddress & address_to_listen_,
        String ssl_cert_file_,
        String ssl_key_file_,
        bool ssl_require_client_auth_,
        String ssl_ca_cert_file_,
        std::optional<StorageID> target_stream_logs,
        const OpenTelemetry::MetricsTargetStreams & target_stream_metrics,
        std::optional<StorageID> target_stream_traces);

    ~OpenTelemetryGRPCServer() override;

    /// Starts the server. A new thread will be created that waits for and accepts incoming connections.
    void start() override;

    /// Stops the server. No new connections will be accepted.
    void stop() override;

    /// Returns the port this server is listening to.
    [[nodiscard]] UInt16 portNumber() const override { return address_to_listen.port(); }

    /// Returns the number of currently handled connections.
    [[nodiscard]] size_t currentConnections() const override { return 0; }

    /// Returns the number of current threads.
    [[nodiscard]] size_t currentThreads() const override { return currentConnections(); }

private:
    std::shared_ptr<grpc::ServerCredentials> makeCredentials();

    IServer & iserver;
    const Poco::Net::SocketAddress address_to_listen;

    String ssl_cert_file;
    String ssl_key_file;
    bool ssl_require_client_auth;
    String ssl_ca_cert_file;

    struct Services;
    std::unique_ptr<Services> services_holder;
    std::unique_ptr<grpc::Server> grpc_server;

    LoggerPtr logger;
};

}

#endif
