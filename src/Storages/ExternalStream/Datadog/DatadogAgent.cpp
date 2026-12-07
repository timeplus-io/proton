#include <Storages/ExternalStream/Datadog/DatadogAgent.h>

#include <DataTypes/DataTypeMap.h>
#include <Interpreters/Context.h>
#include <Server/Common.h>
#include <Server/Datadog/DatadogAgentHandlerFactory.h>
#include <Server/HTTP/HTTPServer.h>

#include <Poco/Net/SecureServerSocket.h>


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
}

namespace ExternalStream
{

DatadogAgent::DatadogAgent(
    StorageID storage_id, StorageInMemoryMetadata storage_metadata, ExternalStreamSettingsPtr settings_, bool /*attach*/, ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(storage_metadata), std::move(settings_), context)
{
    chassert(settings);
    global_context = context->getGlobalContext();
}

DatadogAgent::~DatadogAgent()
{
    shutdown(/*dropping=*/false);
}

void DatadogAgent::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const
{
    if (new_settings->tcp_port.value >= std::numeric_limits<UInt16>::max())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "TCP port={} is invalid for Datadog Agent external stream. Please make sure it is less than 65535",
            new_settings->tcp_port.value);

    if (!context->isExternalTCPServerPortAvailable(new_settings->tcp_port.value))
    {
        if (!change_settings || settings->tcp_port.value != new_settings->tcp_port.value)
            throw Exception(
                ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE,
                "TCP port={} is already occupied for Datadog Agent external stream. Please choose a different TCP port",
                new_settings->tcp_port.value);
    }

    /// validate the schema of configured streams to hold data sent by datadog agents
    bool has_target_stream = false;
    if (!new_settings->metrics_target_stream.value.empty())
    {
        has_target_stream = true;
        StorageID metric_storage = parseStreamName(new_settings->metrics_target_stream.value, context);
        validateMetricStream(metric_storage, context);
    }

    if (!new_settings->logs_target_stream.value.empty())
    {
        has_target_stream = true;
        StorageID log_storage = parseStreamName(new_settings->logs_target_stream.value, context);
        validateLogStream(log_storage, context);
    }

    if (!new_settings->processes_target_stream.value.empty())
    {
        has_target_stream = true;
        StorageID process_storage = parseStreamName(new_settings->processes_target_stream.value, context);
        validateProcessStream(process_storage, context);
    }

    if (!has_target_stream)
    {
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "At least one of 'metrics_target_stream', 'logs_target_stream' and 'process_target_stream' should be configured");
    }
}

void DatadogAgent::shutdown(bool dropping)
{
    if (is_shutdown.test_and_set())
        return;

    if (dropping)
        global_context->deregisterExternalTCPServerPort(settings->tcp_port.value);
}

void DatadogAgent::startup()
{
    StorageExternalStreamImpl::startup();

    server_pool = std::make_unique<Poco::ThreadPool>(3, std::min<int>(static_cast<int>(settings->max_tcp_connections.value), 300));

    try
    {
        run();
    }
    catch (const Poco::Exception &)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Datadog Agent server failed to start on [{}]:{}, reason: {}",
            settings->listen_host.value,
            settings->tcp_port.value,
            getCurrentExceptionMessage(true));
    }
}

std::vector<StorageID> DatadogAgent::getTargetTables() const
{
    std::vector<StorageID> targets;

    auto add_target = [&](const String & target) {
        if (target.empty())
            return;
        try
        {
            targets.push_back(parseStreamName(target, global_context));
        }
        catch (...)
        {
            return;
        }
    };

    add_target(settings->metrics_target_stream.value);
    add_target(settings->logs_target_stream.value);
    add_target(settings->processes_target_stream.value);

    std::sort(targets.begin(), targets.end());
    targets.erase(std::unique(targets.begin(), targets.end()), targets.end());
    return targets;
}

StoragePtr DatadogAgent::getTargetStream(const enum DDADataType data_type) const
{
    if (data_type == DDADataType::Metric)
        return DatabaseCatalog::instance().tryGetTable(parseStreamName(settings->metrics_target_stream.value, global_context), global_context);

    if (data_type == DDADataType::Log)
        return DatabaseCatalog::instance().tryGetTable(parseStreamName(settings->logs_target_stream.value, global_context), global_context);

    if (data_type == DDADataType::Process)
        return DatabaseCatalog::instance().tryGetTable(parseStreamName(settings->processes_target_stream.value, global_context), global_context);

    return nullptr;
}

void DatadogAgent::validateMetricStream(const StorageID & target_storage_id, const ContextPtr & context)
{
    auto target_storage = DatabaseCatalog::instance().tryGetTable(target_storage_id, context);
    if (!target_storage)
        throw Exception(
            ErrorCodes::UNKNOWN_STREAM,
            "Target stream {}.{} doesn't exist for Datadog Agent external stream",
            target_storage_id.database_name,
            target_storage_id.table_name);

    auto target_table_columns = target_storage->getInMemoryMetadataPtr()->getColumns();

    /// Metric stream
    if (target_table_columns.hasPhysical("metric"))
    {
        if (auto physical_col = target_table_columns.getPhysical("metric"); !DB::isString(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'metric' column is not string type which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
    }
    else
        throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
                "Target stream {} doesn't have required column 'metric' which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());

    if (target_table_columns.hasPhysical("points.value"))
    {
        if (auto physical_col = target_table_columns.getPhysical("points.value"); !DB::isFloat(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'points.value' column is not float type which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
    }
    else
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "Target stream {} doesn't have required column 'points.value' which is required by Datadog Agent external stream",
            target_storage->getStorageID().getFullTableName());

    if (target_table_columns.hasPhysical("type"))
    {
        if (auto physical_col = target_table_columns.getPhysical("type"); !DB::isEnum(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'type' column is not enum type which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
    }
    else
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "Target stream {} doesn't have required column 'type' which is required by Datadog Agent external stream",
            target_storage->getStorageID().getFullTableName());
}

void DatadogAgent::validateLogStream(const StorageID & target_storage_id, const ContextPtr & context)
{
    const auto target_storage = DatabaseCatalog::instance().tryGetTable(target_storage_id, context);
    if (!target_storage)
        throw Exception(
            ErrorCodes::UNKNOWN_STREAM,
            "Target stream {}.{} doesn't exist for Datadog Agent external stream",
            target_storage_id.database_name,
            target_storage_id.table_name);

    const auto target_table_columns = target_storage->getInMemoryMetadataPtr()->getColumns();

    /// Log stream, required 'message' and 'timestamp' fields
    if (!target_table_columns.hasPhysical("message"))
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "Target stream {} doesn't have required column 'message' which is required by Datadog Agent external stream",
            target_storage->getStorageID().getFullTableName());

    if (const auto physical_col = target_table_columns.getPhysical("message"); !DB::isString(physical_col.type))
        throw Exception(
            ErrorCodes::TYPE_MISMATCH,
            "Target stream {}'s 'message' column is not string type which is required by Datadog Agent external stream",
            target_storage->getStorageID().getFullTableName());

    if (target_table_columns.hasPhysical("timestamp"))
    {
        if (auto physical_col = target_table_columns.getPhysical("timestamp"); !DB::isInt64(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'timestamp' column is not int64 type which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
    }
    else
        throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
                "Target stream {} doesn't have required column 'timestamp' which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
}

void DatadogAgent::validateProcessStream(const StorageID & target_storage_id, const ContextPtr & context)
{
    auto target_storage = DatabaseCatalog::instance().tryGetTable(target_storage_id, context);
    if (!target_storage)
        throw Exception(
            ErrorCodes::UNKNOWN_STREAM,
            "Target stream {}.{} doesn't exist for Datadog Agent external stream",
            target_storage_id.database_name,
            target_storage_id.table_name);

    auto target_table_columns = target_storage->getInMemoryMetadataPtr()->getColumns();

    /// Process stream, required 'processes.pid' fields
    if (target_table_columns.hasPhysical("processes.pid"))
    {
        if (auto physical_col = target_table_columns.getPhysical("processes.pid"); !DB::isInt(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}'s 'processes.pid' column is not int type which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
    }
    else
        throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
                "Target stream {} doesn't have required column 'processes.pid' which is required by Datadog Agent external stream",
                target_storage->getStorageID().getFullTableName());
}

void DatadogAgent::run()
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
            "datadog",
            "Datadog (secure): https://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context),
                std::make_shared<DatadogAgentHandlerFactory>(*this),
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
            "datadog-dda",
            "Datadog dda: http://" + address.toString(),
            std::make_unique<HTTPServer>(
                std::make_shared<HTTPContext>(global_context),
                std::make_shared<DatadogAgentHandlerFactory>(*this),
                *server_pool,
                socket,
                http_params));
    }

    server->start();

    global_context->registerExternalTCPServerPort(settings->tcp_port.value);

    LOG_INFO(StorageExternalStreamImpl::logger, "Datadog Agent server listening on host={} tcp_port={}", settings->listen_host.value, settings->tcp_port.value);
}

Poco::Util::LayeredConfiguration & DatadogAgent::config() const
{
    static class Dummy : public Poco::Util::LayeredConfiguration
    {
    } dummy;
    return dummy;
}

}
}
