#include <ExternalProtocols/Splunk/S2SV4InputConfig.h>

#include <DataTypes/DataTypeMap.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Server/Common.h>
#include <Server/SplunkS2STCPHandlerFactory.h>
#include <Server/TCPServer.h>
#include <Storages/ExternalStream/Splunk/SplunkS2S.h>

#include <boost/algorithm/string.hpp>
#include "Storages/ExternalStream/ExternalStreamSettings.h"

#include <algorithm>
#include <limits>

#if USE_SSL
#include <Poco/Net/SecureServerSocket.h>
#endif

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
extern const int UNKNOWN_STREAM;
extern const int SUPPORT_IS_DISABLED;
}

namespace ExternalStream
{

namespace
{

class DummyLayered final : public Poco::Util::LayeredConfiguration
{
public:
    ~DummyLayered() override = default;
};

void validateTargetStream(const StorageID & target_storage_id, const ContextPtr & context)
{
    auto target_storage = DatabaseCatalog::instance().tryGetTable(target_storage_id, context);
    if (!target_storage)
        throw Exception(
            ErrorCodes::UNKNOWN_STREAM,
            "Target stream {}.{} doesn't exist for Splunk S2S external stream",
            target_storage_id.database_name,
            target_storage_id.table_name);

    auto target_table_columns = target_storage->getInMemoryMetadataPtr()->getColumns();

    for (const auto * required_column : {"_raw", "host", "source", "sourcetype", "_index"})
    {
        if (!target_table_columns.hasPhysical(required_column))
            throw Exception(
                ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
                "Target stream {}.{} doesn't have required column '{}' which is required by Splunk S2S external stream",
                target_storage_id.database_name,
                target_storage_id.table_name,
                required_column);

        auto physical_col = target_table_columns.getPhysical(required_column);
        if (!DB::isString(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}.{}'s '{}' column is not string type which is required by Splunk S2S external stream",
                target_storage_id.database_name,
                target_storage_id.table_name,
                required_column);
    }

    if (target_table_columns.hasPhysical("fields"))
    {
        auto physical_col = target_table_columns.getPhysical("fields");
        if (!DB::isMap(physical_col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}.{}'s 'fields' column is not map type which is required by Splunk S2S external stream",
                target_storage_id.database_name,
                target_storage_id.table_name);


        const auto * map_type = static_cast<const DataTypeMap *>(physical_col.type.get());
        if (!DB::isString(map_type->getKeyType()) || !DB::isString(map_type->getValueType()))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}.{}'s 'fields' column is not map(string, string) type which is required by Splunk S2S external stream",
                target_storage_id.database_name,
                target_storage_id.table_name);
    }
}

}

SplunkS2S::SplunkS2S(
    StorageID storage_id, StorageInMemoryMetadata metadata, ExternalStreamSettingsPtr settings_, bool /*attach*/, ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(metadata), std::move(settings_), context)
{
    chassert(settings);
    global_context = context->getGlobalContext();
}

SplunkS2S::~SplunkS2S()
{
    shutdown(/*dropping=*/false);
}

void SplunkS2S::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const
{
    /// Validate settings
    if (new_settings->version.value != "v4")
        throw Exception(ErrorCodes::UNSUPPORTED, "Only Splunk S2S v4 is supported, got version='{}'", new_settings->version.value);

    if (new_settings->target_stream.value.empty())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "A target stream is required to hold the incoming parsed packets for Splunk S2S external stream");

    auto new_target_storage = parseStreamName(new_settings->target_stream.value, context);
    validateTargetStream(new_target_storage, context);

    if (new_settings->tcp_port.value >= std::numeric_limits<UInt16>::max())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "TCP port={} is invalid for Splunk S2S external stream. Please make sure it is less than 65535",
            new_settings->tcp_port.value);

    if (!context->isExternalTCPServerPortAvailable(new_settings->tcp_port.value))
    {
        if (!change_settings || settings->tcp_port.value != new_settings->tcp_port.value)
            throw Exception(
                ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE,
                "TCP port={} is already occupied for Splunk S2S external stream. Please choose a different TCP port",
                new_settings->tcp_port.value);
    }
}

void SplunkS2S::shutdown(bool dropping)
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

void SplunkS2S::startup()
{
    StorageExternalStreamImpl::startup();

    target_storage = parseStreamName(settings->target_stream.value, global_context);
    server_pool = std::make_unique<Poco::ThreadPool>(3, std::min<int>(static_cast<int>(settings->max_tcp_connections.value), 300));

    try
    {
        run();
    }
    catch (const Poco::Exception &)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Splunk S2S server failed to start on [{}]:{}, reason: {}",
            settings->listen_host.value,
            settings->tcp_port.value,
            getCurrentExceptionMessage(true));

        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "Splunk S2S server failed to start on [{}]:{}, reason: {}",
            settings->listen_host.value,
            settings->tcp_port.value,
            getCurrentExceptionMessage(false));
    }
}

void SplunkS2S::run()
{
    /// Startup the server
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
            "splk-s2s-s",
            "Splunk S2S protocol (secure): " + address.toString(),
            std::make_unique<TCPServer>(
                new SplunkS2STCPHandlerFactory(*this, /*secure_=*/true, getS2SConfig()),
                *server_pool,
                socket,
                new Poco::Net::TCPServerParams));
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
            "splk-s2s",
            "Splunk S2S protocol: " + address.toString(),
            std::make_unique<TCPServer>(
                new SplunkS2STCPHandlerFactory(*this, /*secure_=*/false, getS2SConfig()),
                *server_pool,
                socket,
                new Poco::Net::TCPServerParams));
    }

    server->start();

    global_context->registerExternalTCPServerPort(settings->tcp_port.value);

    LOG_INFO(
        StorageExternalStreamImpl::logger,
        "Splunk S2S server listening on host={} tcp_port={} tls={}",
        settings->listen_host.value,
        settings->tcp_port.value,
        !tls_context.isNull());
}

SPLK::S2SV4InputConfigPtr SplunkS2S::getS2SConfig() const
{
    auto config = std::make_shared<SPLK::S2SV4InputConfig>();
    config->drop_control_fields = settings->drop_control_fields.value;
    config->extract_metrics = settings->extract_metrics.value;
    config->use_forwarder_timezone = settings->use_forwarder_timezone.value;
    config->max_channels = settings->max_channels.value;
    config->channel_idle_timeout_ms = static_cast<int64_t>(settings->channel_idle_timeout_ms.value);
    config->event_breaker = settings->event_breaker.value;
    config->event_breaker_buffer_timeout_ms = static_cast<int64_t>(settings->event_breaker_buffer_timeout_ms.value);
    config->force_break_event_size = settings->force_break_event_size.value;

    /// `batch_size` is shared with the NATS JetStream settings, which define it once. Keep the S2S
    /// default (1000) when the setting is not explicitly configured.
    config->batch_size = settings->batch_size.changed ? settings->batch_size.value : 1000;
    config->batch_timeout_ms = static_cast<int64_t>(settings->batch_timeout_ms.value);
    config->receive_buffer_size = settings->receive_buffer_size.value;
    config->idle_connection_timeout = settings->idle_connection_timeout.value;

    auto target_id = parseStreamName(settings->target_stream.value, global_context);
    config->target_stream_db.swap(target_id.database_name);
    config->target_stream.swap(target_id.table_name);

    /// TODO, use named collection
    if (!settings->tokens.value.empty())
    {
        std::vector<std::string> tokens;
        boost::split(tokens, settings->tokens.value, boost::is_any_of(";"));
        for (auto & token : tokens)
        {
            if (!token.empty())
                config->tokens.insert(std::move(token));
        }
    }

    config->validate();

    return config;
}

Poco::Util::LayeredConfiguration & SplunkS2S::config() const
{
    static DummyLayered dummy;
    return dummy;
}

}

}
