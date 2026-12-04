#include <Storages/ExternalStream/Elastic/ElasticHTTP.h>

#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Server/Common.h>
#include <Server/ElasticHTTPHandlerFactory.h>
#include <Server/HTTP/HTTPServer.h>
#include <Storages/ExternalStream/ExternalStreamSettings.h>

#include <Poco/Net/SecureServerSocket.h>
#include <Poco/ThreadPool.h>

#include <algorithm>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int UNSUPPORTED;
extern const int INVALID_CONFIG_PARAMETER;
extern const int TCP_PORT_IS_NOT_AVAILABLE;
extern const int NETWORK_ERROR;
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int TYPE_MISMATCH;
extern const int SUPPORT_IS_DISABLED;
}

namespace ExternalStream
{

ElasticHTTP::ElasticHTTP(
    StorageID storage_id, StorageInMemoryMetadata storage_metadata, ExternalStreamSettingsPtr settings_, bool /*attach*/, ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(storage_metadata), std::move(settings_), context)
{
    chassert(settings);
    global_context = context->getGlobalContext();
}

ElasticHTTP::~ElasticHTTP()
{
    shutdown(/*dropping=*/false);
}

void ElasticHTTP::validate(const ContextPtr & context) const
{
    validateSettings(settings, false, context);
    validateTargetStream(context);
}

void ElasticHTTP::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const
{
    if (new_settings->tcp_port.value >= std::numeric_limits<UInt16>::max())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "tcp_port={} is invalid for Elastic HTTP external stream. Please make sure it is less than 65535",
            new_settings->tcp_port.value);

    if (!context->isExternalTCPServerPortAvailable(new_settings->tcp_port.value))
    {
        if (!change_settings || new_settings->tcp_port.value != settings->tcp_port.value)
            throw Exception(
                ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE,
                "tcp_port={} is already occupied for Elastic HTTP external stream. Please choose a different port",
                new_settings->tcp_port.value);
    }
}

void ElasticHTTP::shutdown(bool dropping)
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

void ElasticHTTP::startup()
{
    StorageExternalStreamImpl::startup();

    try
    {
        server_pool = std::make_unique<Poco::ThreadPool>(3, std::min<int>(static_cast<int>(settings->max_tcp_connections.value), 300));

        auto parsed_storage_id = parseStreamName(settings->target_stream.value, global_context);
        auto storage = DatabaseCatalog::instance().getTable(parsed_storage_id, global_context);
        auto target_table_columns = storage->getInMemoryMetadataPtr()->getColumns();
        target_storage_id = storage->getStorageID();
        has_default_id = target_table_columns.hasDefault("_id");

        run();
    }
    catch (const Poco::Exception &)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Elastic HTTP server failed to start on [{}]:{}, reason: {}",
            settings->listen_host.value,
            settings->tcp_port.value,
            getCurrentExceptionMessage(true));
    }
}

const StorageID & ElasticHTTP::getTargetStorageID()
{
    chassert(target_storage_id);
    return *target_storage_id;
}

void ElasticHTTP::validateTargetStream(const ContextPtr & context) const
{
    auto parsed_storage_id = parseStreamName(settings->target_stream.value, context);
    auto storage = DatabaseCatalog::instance().getTable(parsed_storage_id, context);
    auto target_table_columns = storage->getInMemoryMetadataPtr()->getColumns();

    for (const auto * required_column : {"_index", "_id", "_raw"})
    {
        if (!target_table_columns.hasPhysical(required_column))
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
                "Target stream {} doesn't have required column '{}' which is required by Elastic HTTP external stream",
                storage->getStorageID().getFullTableName(),
                required_column);

        auto physical_col = target_table_columns.getPhysical(required_column);
        if (!DB::isString(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s '{}' column is not string type which is required by Elastic HTTP external stream",
                storage->getStorageID().getFullTableName(),
                required_column);
    }
}

void ElasticHTTP::run()
{
    /// Startup the server
    const Settings & global_settings = global_context->getSettingsRef();
    Poco::Net::HTTPServerParams::Ptr http_params = new Poco::Net::HTTPServerParams;
    http_params->setTimeout(global_settings.http_receive_timeout);
    http_params->setKeepAliveTimeout(global_settings.http_keep_alive_timeout);

    if (settings->secure.value)
    {
        /// HTTP with SSL
#if USE_SSL
        Poco::Net::SecureServerSocket socket;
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
            "elastic-http-s",
            "Elastic HTTP (secure): https://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context),
                std::make_shared<ElasticHTTPRequestHandlerFactory>(*this),
                *server_pool,
                socket,
                http_params));
#else
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED, "HTTPS protocol is disabled because Poco library was built without NetSSL support.");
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
            "elastic-http",
            "Elastic HTTP: http://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context),
                std::make_shared<ElasticHTTPRequestHandlerFactory>(*this),
                *server_pool,
                socket,
                http_params));
    }

    server->start();

    global_context->registerExternalTCPServerPort(settings->tcp_port.value);

    LOG_INFO(StorageExternalStreamImpl::logger, "Elastic HTTP server listening on host={} tcp_port={}", settings->listen_host.value, settings->tcp_port.value);
}

Poco::Util::LayeredConfiguration & ElasticHTTP::config() const
{
    static class Dummy : public Poco::Util::LayeredConfiguration
    {

    } dummy;
    return dummy;
}

}
}
