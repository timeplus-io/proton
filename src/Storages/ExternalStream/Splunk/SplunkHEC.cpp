#include <Storages/ExternalStream/Splunk/SplunkHEC.h>

#include <DataTypes/DataTypeMap.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Server/Common.h>
#include <Server/HTTP/HTTPServer.h>
#include <Server/SplunkHECHandlerFactory.h>
#include <Storages/AlterCommands.h>
#include <Storages/ExternalStream/ExternalStreamSettings.h>

#include <Poco/ThreadPool.h>

#include <algorithm>
#include <limits>

#if USE_SSL
#include <Poco/Net/SecureServerSocket.h>
#endif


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
extern const int UNKNOWN_STREAM;
extern const int UNSUPPORTED;
}

namespace ExternalStream
{

SplunkHEC::SplunkHEC(
    StorageID storage_id,
    StorageInMemoryMetadata storage_metadata,
    ExternalStreamSettingsPtr settings_,
    bool /*attach*/,
    ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(storage_metadata), std::move(settings_), context)
{
    chassert(settings);

    /// Use external stream UUID when token is not set.
    if (settings->token.value.empty())
        settings->token.value = toString(getStorageID().uuid);

    global_context = context->getGlobalContext();
}

SplunkHEC::~SplunkHEC()
{
    shutdown(/*dropping=*/false);
}

void SplunkHEC::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context_) const
{
    if (new_settings->tcp_port.value >= std::numeric_limits<UInt16>::max())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "TCP port={} is invalid for Splunk HEC external stream. Please make sure it is less than 65535",
            new_settings->tcp_port.value);

    if (!context_->isExternalTCPServerPortAvailable(new_settings->tcp_port.value))
    {
        if (!change_settings || settings->tcp_port.value != new_settings->tcp_port.value)
            throw Exception(
                ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE,
                "TCP port={} is already occupied for Splunk HEC external stream. Please choose a different TCP port",
                new_settings->tcp_port.value);
    }

    if (new_settings->target_stream.value.empty())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "A target stream is required to hold the incoming parsed packets for Splunk HEC external stream");

    validateTargetStream(parseStreamName(new_settings->target_stream.value, context_), context_);
}

void SplunkHEC::shutdown(bool dropping)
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

void SplunkHEC::startup()
{
    StorageExternalStreamImpl::startup();

    target_storage_id = parseStreamName(settings->target_stream.value, global_context);
    server_pool = std::make_unique<Poco::ThreadPool>(3, std::min<int>(static_cast<int>(settings->max_tcp_connections.value), 300));

    try
    {
        run();
    }
    catch (const Poco::Exception &)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Splunk HEC server failed to start on [{}]:{}, reason: {}",
            settings->listen_host.value,
            settings->tcp_port.value,
            getCurrentExceptionMessage(true));

        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "Splunk HEC server failed to start on [{}]:{}, reason: {}",
            settings->listen_host.value,
            settings->tcp_port.value,
            getCurrentExceptionMessage(false));
    }
}

StoragePtr SplunkHEC::getTargetStream(const String & token, ContextPtr context) const
{
    /// Token verification
    if (settings->token.value != token)
        return nullptr;

    return DatabaseCatalog::instance().tryGetTable(*target_storage_id, context);
}

void SplunkHEC::validateTargetStream(const StorageID & storage_id, const ContextPtr & context) const
{
    auto target_storage = DatabaseCatalog::instance().tryGetTable(storage_id, context);
    if (!target_storage)
        throw Exception(
            ErrorCodes::UNKNOWN_STREAM,
            "Target stream {}.{} doesn't exist for Splunk HEC external stream",
            storage_id.database_name,
            storage_id.table_name);

    auto target_table_columns = target_storage->getInMemoryMetadataPtr()->getColumns();

    for (const auto * required_column : {"_raw", "host", "source", "sourcetype", "_index"})
    {
        if (!target_table_columns.hasPhysical(required_column))
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
                "Target stream {} doesn't have required column '{}' which is required by Splunk HEC external stream",
                target_storage->getStorageID().getFullTableName(),
                required_column);

        auto physical_col = target_table_columns.getPhysical(required_column);
        if (!DB::isString(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s '{}' column is not string type which is required by Splunk HEC external stream",
                target_storage->getStorageID().getFullTableName(),
                required_column);
    }

    if (target_table_columns.hasPhysical("fields"))
    {
        auto physical_col = target_table_columns.getPhysical("fields");
        if (!DB::isMap(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'fields' column is not map type which is required by Splunk HEC external stream",
                target_storage->getStorageID().getFullTableName());


        const auto * map_type = static_cast<const DataTypeMap *>(physical_col.type.get());
        if (!DB::isString(map_type->getKeyType()) || !DB::isString(map_type->getValueType()))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'fields' column is not map(string, string) type which is required by Splunk HEC external stream",
                target_storage->getStorageID().getFullTableName());
    }
}

void SplunkHEC::run()
{
    /// Startup the server
    const Settings & global_settings = global_context->getSettingsRef();
    Poco::Net::HTTPServerParams::Ptr http_params = new Poco::Net::HTTPServerParams;
    http_params->setTimeout(global_settings.http_receive_timeout);
    http_params->setKeepAliveTimeout(global_settings.http_keep_alive_timeout);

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
            "splk-hec-s",
            "Splunk HEC (secure): https://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context),
                std::make_shared<SplunkHECRequestHandlerFactory>(*this),
                *server_pool,
                socket,
                http_params));
#else
        throw Exception{
            ErrorCodes::SUPPORT_IS_DISABLED, "HTTPS protocol is disabled because Poco library was built without NetSSL support"};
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
            "splk-hec",
            "Splunk HEC: http://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context),
                std::make_shared<SplunkHECRequestHandlerFactory>(*this),
                *server_pool,
                socket,
                http_params));
    }

    server->start();

    global_context->registerExternalTCPServerPort(settings->tcp_port.value);

    LOG_INFO(
        StorageExternalStreamImpl::logger,
        "Splunk HEC server listening on host={} tcp_port={} tls={}",
        settings->listen_host.value,
        settings->tcp_port.value,
        !tls_context.isNull());
}

Poco::Util::LayeredConfiguration & SplunkHEC::config() const
{
    static class Dummy : public Poco::Util::LayeredConfiguration
    {
    } dummy;
    return dummy;
}

}
}
