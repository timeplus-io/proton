#include <Storages/ExternalStream/OpenTelemetry/OpenTelemetry.h>

#include <Interpreters/Context.h>
#include <Server/Common.h>
#include <Server/HTTP/HTTPServer.h>
#include <Server/OpenTelemetry/OpenTelemetryGRPCServer.h>
#include <Server/OpenTelemetry/OpenTelemetryHandlerFactory.h>
#include <Storages/ExternalStream/ExternalStreamSettings.h>

#include <Poco/Net/SecureServerSocket.h>

#include <optional>


namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_CONFIG_PARAMETER;
extern const int NETWORK_ERROR;
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int SUPPORT_IS_DISABLED;
extern const int TCP_PORT_IS_NOT_AVAILABLE;
extern const int TYPE_MISMATCH;
}

namespace ExternalStream
{

OpenTelemetry::OpenTelemetry(
    StorageID storage_id,
    StorageInMemoryMetadata storage_metadata,
    ExternalStreamSettingsPtr settings_,
    bool /*attach*/,
    ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(storage_metadata), std::move(settings_), context)
{
    chassert(settings);
    global_context = context->getGlobalContext();
}

OpenTelemetry::~OpenTelemetry()
{
    shutdown(/*dropping=*/false);
}

void OpenTelemetry::validate(const ContextPtr & context) const
{
    validateSettings(settings, false, context);
    validateTargetStreams(context);
}

void OpenTelemetry::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const
{
    if (new_settings->tcp_port.value >= std::numeric_limits<UInt16>::max())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "TCP port={} is invalid for OpenTelemetry input. Please make sure it is less than 65535",
            new_settings->tcp_port.value);

    if (!context->isExternalTCPServerPortAvailable(new_settings->tcp_port.value))
    {
        if (!change_settings || settings->tcp_port.value != new_settings->tcp_port.value)
            throw Exception(
                ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE,
                "TCP port={} is already occupied for OpenTelemetry Input. Please choose a different TCP port",
                new_settings->tcp_port.value);
    }

    if (new_settings->protocol.value != "grpc" && new_settings->protocol.value != "http")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "OpenTelemetry 'protocol' setting '{}' is neither 'grpc' nor 'http'", new_settings->protocol.value);

    if (new_settings->protocol.value == "grpc" && !new_settings->ssl_key_passphrase.value.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "gRPC server does not support ssl_key_passphrase");
}

void OpenTelemetry::validateTargetStreams(const ContextPtr & context) const
{
    auto verify_stream = [&context](const String & stream_name) {
        if (!stream_name.empty())
        {
            auto stream_id = parseStreamName(stream_name, context);
            auto target = DatabaseCatalog::instance().tryGetTable(stream_id, context);
            if (!target)
                throw Exception(
                    ErrorCodes::UNKNOWN_STREAM, "Target stream {}.{} doesn't exist", stream_id.database_name, stream_id.table_name);
        }
    };

    verify_stream(settings->logs_target_stream);
    verify_stream(settings->metrics_gauge_target_stream);
    verify_stream(settings->metrics_sum_target_stream);
    verify_stream(settings->metrics_histogram_target_stream);
    verify_stream(settings->metrics_exponential_histogram_target_stream);
    verify_stream(settings->metrics_summary_target_stream);
    verify_stream(settings->traces_target_stream);
}

void OpenTelemetry::startup()
try
{
    StorageExternalStreamImpl::startup();

    auto parse_stream_name = [this](const String & stream_name) -> std::optional<StorageID> {
        std::optional<StorageID> stream_id;
        if (!stream_name.empty())
            stream_id = parseStreamName(stream_name, global_context);
        return stream_id;
    };
    logs_target_stream = parse_stream_name(settings->logs_target_stream);
    metrics_target_streams = {
        .gauge = parse_stream_name(settings->metrics_gauge_target_stream),
        .sum = parse_stream_name(settings->metrics_sum_target_stream),
        .histogram = parse_stream_name(settings->metrics_histogram_target_stream),
        .exponential_histogram = parse_stream_name(settings->metrics_exponential_histogram_target_stream),
        .summary = parse_stream_name(settings->metrics_summary_target_stream),
    };
    traces_target_stream = parse_stream_name(settings->traces_target_stream);

    run();
}
catch (const Poco::Exception &)
{
    LOG_ERROR(
        StorageExternalStreamImpl::logger,
        "OpenTelemetry input server failed to start on [{}]:{}, reason: {}",
        settings->listen_host.value,
        settings->tcp_port.value,
        getCurrentExceptionMessage(true));
}

void OpenTelemetry::shutdown(bool dropping)
{
    if (is_shutdown.test_and_set())
        return;

    if (server)
        server->stop();

    if (server_pool)
        server_pool->joinAll();

    server.reset();
    server_pool.reset();

    if (dropping)
        global_context->deregisterExternalTCPServerPort(settings->tcp_port.value);
}

void OpenTelemetry::createGRPCServer()
{
#if USE_GRPC
    auto address = makeSocketAddress(settings->listen_host.value, settings->tcp_port.value, StorageExternalStreamImpl::logger.get());
    auto grpc_server = std::make_unique<OpenTelemetryGRPCServer>(
        *this,
        address,
        settings->ssl_cert_file.value,
        settings->ssl_key_file.value,
        settings->ssl_require_client_auth.value,
        settings->ssl_ca_cert_file.value,
        logs_target_stream,
        metrics_target_streams,
        traces_target_stream);

    server = std::make_unique<ProtocolServerAdapter>(
        settings->listen_host.value, "otel-grpc", "OpenTelemetry gRPC protocol: " + address.toString(), std::move(grpc_server));
#else
    throw Exception{ErrorCodes::SUPPORT_IS_DISABLED, "GRPC is disabled in current build."};
#endif
}

void OpenTelemetry::createHTTPServer()
{
    server_pool = std::make_unique<Poco::ThreadPool>(3, std::min<int>(static_cast<int>(settings->max_tcp_connections.value), 300));

    const Settings & global_settings = global_context->getSettingsRef();
    Poco::Net::HTTPServerParams::Ptr http_params = new Poco::Net::HTTPServerParams;
    http_params->setTimeout(global_settings.http_receive_timeout);
    http_params->setKeepAliveTimeout(global_settings.http_keep_alive_timeout);

    auto factory = std::make_shared<OpenTelemetryHandlerFactory>(*this, logs_target_stream, metrics_target_streams, traces_target_stream);

    auto tls_context = getTLSContext(settings);
    if (tls_context)
    {
#if USE_SSL
        Poco::Net::SecureServerSocket socket(tls_context);
        auto address = socketBindListen(
            socket,
            settings->listen_host.value,
            settings->tcp_port.value,
            /*listen_backlog=*/4096,
            /*listen_reuse_port=*/false,
            /*secure=*/true,
            StorageExternalStreamImpl::logger.get());

        socket.setReceiveTimeout(settings->receive_timeout.value * Poco::Timespan::SECONDS);
        socket.setSendTimeout(settings->send_timeout.value * Poco::Timespan::SECONDS);

        server = std::make_unique<ProtocolServerAdapter>(
            settings->listen_host.value,
            "otel-https",
            "OpenTelemetry (secure): https://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context), std::move(factory), *server_pool, socket, http_params));
#else
        throw Exception{
            ErrorCodes::SUPPORT_IS_DISABLED, "HTTPS protocol is disabled because Poco library was built without NetSSL support."};
#endif
    }
    else
    {
        Poco::Net::ServerSocket socket;
        auto address = socketBindListen(
            socket,
            settings->listen_host.value,
            settings->tcp_port.value,
            /*listen_backlog=*/4096,
            /*listen_reuse_port=*/false,
            /*secure=*/false,
            StorageExternalStreamImpl::logger.get());

        socket.setReceiveTimeout(settings->receive_timeout.value * Poco::Timespan::SECONDS);
        socket.setSendTimeout(settings->send_timeout.value * Poco::Timespan::SECONDS);

        server = std::make_unique<ProtocolServerAdapter>(
            settings->listen_host.value,
            "otel-http",
            "OpenTelemetry: http://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context), std::move(factory), *server_pool, socket, http_params));
    }
}

void OpenTelemetry::run()
{
    if (settings->protocol.value == "grpc")
        createGRPCServer();
    else
        createHTTPServer();

    server->start();
    global_context->registerExternalTCPServerPort(settings->tcp_port.value);

    LOG_INFO(
        StorageExternalStreamImpl::logger,
        "OpenTelemetry input server listening on host={} tcp_port={} protocol={}",
        settings->listen_host.value,
        settings->tcp_port.value,
        settings->protocol.value);
}

Poco::Util::LayeredConfiguration & OpenTelemetry::config() const
{
    static class Dummy : public Poco::Util::LayeredConfiguration
    {
    } dummy;
    return dummy;
}

}
}
