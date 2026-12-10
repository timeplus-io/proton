#include <Storages/ExternalStream/Syslog/Syslog.h>
#include <Storages/ExternalStream/Syslog/SyslogAccessFilter.h>

#include <Cluster/Common/TimeWheel/TimerService.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <ExternalProtocols/Syslog/EventSink.h>
#include <ExternalProtocols/Syslog/SyslogTCPHandlerFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Server/Common.h>
#include <Server/TCPServer.h>
#include <Common/logger_useful.h>


#if USE_SSL
#include <Poco/Crypto/RSAKey.h>
#include <Poco/Crypto/X509Certificate.h>
#include <Poco/Net/Context.h>
#include <Poco/Net/SecureServerSocket.h>
#endif

#include <boost/algorithm/string.hpp>
#include <Common/re2.h>

#if USE_SSL
#include <openssl/ssl.h>
#include <fmt/ranges.h>
#endif


namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_CONFIG_PARAMETER;
extern const int TCP_PORT_IS_NOT_AVAILABLE;
extern const int NETWORK_ERROR;
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int TYPE_MISMATCH;
extern const int UNKNOWN_STREAM;
extern const int BAD_ARGUMENTS;
extern const int SUPPORT_IS_DISABLED;
}

namespace ExternalStream
{

namespace
{

/// Dummy LayeredConfiguration for IServer interface
class DummyLayeredConfiguration final : public Poco::Util::LayeredConfiguration
{
public:
    ~DummyLayeredConfiguration() override = default;
};

/// Required columns for syslog target stream with their expected types
struct RequiredColumn
{
    const char * name;
    std::function<bool(const DataTypePtr &)> type_checker;
};

/// Required columns that must exist in target stream
const std::vector<RequiredColumn> REQUIRED_COLUMNS = {
    {"_raw", [](const DataTypePtr & type) { return isString(type); }},
    {"_time", [](const DataTypePtr & type) { return isDateTime64(type); }},
    {"host", [](const DataTypePtr & type) { return isString(type); }},
    {"facility", [](const DataTypePtr & type) { return isUInt8(type); }},
    {"facilityName", [](const DataTypePtr & type) { return isString(type); }},
    {"severity", [](const DataTypePtr & type) { return isUInt8(type); }},
    {"severityName", [](const DataTypePtr & type) { return isString(type); }},
    {"appname", [](const DataTypePtr & type) { return isString(type); }},
    {"procid", [](const DataTypePtr & type) { return isString(type); }},
    {"msgid", [](const DataTypePtr & type) { return isString(type); }},
    {"message", [](const DataTypePtr & type) { return isString(type); }},
};

/// Optional columns with type requirements
const std::vector<RequiredColumn> OPTIONAL_COLUMNS = {
    {"structuredData",
     [](const DataTypePtr & type) {
         if (!isMap(type))
             return false;
         const auto * map_type = static_cast<const DataTypeMap *>(type.get());
         return isString(map_type->getKeyType()) && isString(map_type->getValueType());
     }},
    {"__srcIpPort", [](const DataTypePtr & type) { return isString(type); }},
    {"__syslogFail", [](const DataTypePtr & type) { return isBool(type) || isUInt8(type); }},
    {"_tp_time", [](const DataTypePtr & type) { return isDateTime64(type); }},
};

#if USE_SSL
std::optional<int> parseTLSVersion(const String & version)
{
    if (version.empty())
        return std::nullopt;

    String normalized = boost::algorithm::to_lower_copy(version);
    boost::replace_all(normalized, " ", "");
    boost::replace_all(normalized, "_", "");
    boost::replace_all(normalized, "-", "");
    boost::replace_all(normalized, ".", "");

    if (boost::algorithm::starts_with(normalized, "tls"))
        normalized = normalized.substr(3);
    else if (boost::algorithm::starts_with(normalized, "ssl"))
        normalized = normalized.substr(3);

    if (!normalized.empty() && normalized[0] == 'v')
        normalized = normalized.substr(1);

    if (normalized == "10" || normalized == "1")
        return TLS1_VERSION;
#if defined(TLS1_1_VERSION)
    if (normalized == "11")
        return TLS1_1_VERSION;
#endif
#if defined(TLS1_2_VERSION)
    if (normalized == "12")
        return TLS1_2_VERSION;
#endif
#if defined(TLS1_3_VERSION)
    if (normalized == "13")
        return TLS1_3_VERSION;
#endif

    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unsupported TLS version: {}", version);
}

int relaxedClientCertificateVerifier(int, X509_STORE_CTX *)
{
    /// Accept any certificate but still require presence when SSL_VERIFY_FAIL_IF_NO_PEER_CERT is set.
    return 1;
}
#endif
}

Syslog::Syslog(
    StorageID storage_id,
    StorageInMemoryMetadata metadata,
    std::unique_ptr<ExternalStreamSettings> settings_,
    bool /*attach*/,
    ContextPtr context_)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(metadata), std::move(settings_), context_)
    , counter(std::make_shared<ExternalStreamCounter>())
{
    global_context = context_->getGlobalContext();

    applySyslogDefaults();

    syslog_config = buildSyslogConfig();

    access_filter = std::make_shared<DB::Syslog::SyslogAccessFilter>(*syslog_config);

    auto target_id = parseStreamName(settings->target_stream.value, global_context);
    target_storage = DatabaseCatalog::instance().getTable(target_id, global_context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr();
    target_header = target_metadata->getSampleBlock();

    event_sink = std::make_shared<DB::Syslog::EventSink>(syslog_config, target_storage, global_context, counter, StorageExternalStreamImpl::logger);

    syslog_handler = std::make_shared<DB::Syslog::SyslogHandler>(
        syslog_config,
        counter,
        access_filter,
        [this](DB::Syslog::ParsedMessage && msg, const String & source_ip, UInt16 source_port, bool is_udp) {
            ingestMessage(std::move(msg), source_ip, source_port, is_udp);
        },
        StorageExternalStreamImpl::logger);

    if (getInMemoryMetadataPtr()->getColumns().empty())
    {
        auto metadata_ = getInMemoryMetadata();
        metadata_.setColumns(target_metadata->getColumns());
        setInMemoryMetadata(metadata_);
    }
}

Syslog::~Syslog()
{
    shutdown(/*dropping=*/false);
}

Poco::Util::LayeredConfiguration & Syslog::config() const
{
    static DummyLayeredConfiguration dummy;
    return dummy;
}

DB::Syslog::SyslogInputConfigPtr Syslog::buildSyslogConfig() const
{
    auto config = std::make_shared<DB::Syslog::SyslogInputConfig>();

    /// Target stream
    auto target_storage_id = parseStreamName(settings->target_stream.value, global_context);
    config->target_stream_db = target_storage_id.database_name;
    config->target_stream = target_storage_id.table_name;

    /// Transport settings
    config->listen_host = settings->listen_host.value;
    config->udp_port = static_cast<UInt16>(settings->udp_port.value);
    config->tcp_port = static_cast<UInt16>(settings->tcp_port.value);

    /// TLS settings
    config->tls_cert_file = settings->ssl_cert_file.value;
    config->tls_key_file = settings->ssl_key_file.value;
    config->tls_ca_cert_file = settings->ssl_ca_cert_file.value;
    config->tls_key_passphrase = settings->ssl_key_passphrase.value;
    config->tls_use_system_ca = settings->ssl_use_system_ca.value;
    config->tls_require_client_auth = settings->ssl_require_client_auth.value;
    config->tls_validate_client_cert = settings->ssl_validate_client_cert.value && !settings->skip_ssl_cert_check.value;
    config->tls_client_common_name_regex
        = settings->ssl_client_common_name_regex.value.empty() ? ".*" : settings->ssl_client_common_name_regex.value;
    config->tls_handshake_timeout_ms = settings->ssl_handshake_timeout_ms.value;
    config->tls_min_version = settings->ssl_min_tls_version.value.empty() ? "TLS1.2" : settings->ssl_min_tls_version.value;
    config->tls_max_version = settings->ssl_max_tls_version.value;
#if USE_SSL
    config->tls_min_version_value = parseTLSVersion(config->tls_min_version);
    config->tls_max_version_value = parseTLSVersion(config->tls_max_version);
#endif
    if (!config->tls_client_common_name_regex.empty() && config->tls_client_common_name_regex != ".*")
        config->tls_client_common_name_pattern = std::make_shared<re2::RE2>(config->tls_client_common_name_regex);

    /// Security
    config->ip_allowlist_regex = settings->ip_allowlist_regex.value;
    config->ip_denylist_regex = settings->ip_denylist_regex.value;

    /// Parsing
    config->default_timezone = settings->default_timezone.value;
    config->single_msg_per_udp = settings->single_msg_per_udp.value;
    config->allow_nonstandard_appname = settings->allow_nonstandard_appname.value;

    /// Field filtering
    if (!settings->fields_to_keep.value.empty())
    {
        std::vector<String> fields;
        boost::split(fields, settings->fields_to_keep.value, boost::is_any_of(","));
        for (auto & f : fields)
        {
            boost::trim(f);
            if (!f.empty())
                config->fields_to_keep.push_back(f);
        }
    }
    if (!settings->fields_to_drop.value.empty())
    {
        std::vector<String> fields;
        boost::split(fields, settings->fields_to_drop.value, boost::is_any_of(","));
        for (auto & f : fields)
        {
            boost::trim(f);
            if (!f.empty())
                config->fields_to_drop.push_back(f);
        }
    }

    /// Limits
    config->max_tcp_connections = settings->max_tcp_connections.value;
    config->max_connections_per_ip = settings->max_connections_per_ip.value;
    config->tcp_idle_timeout = settings->idle_connection_timeout.value;
    config->tcp_max_lifespan = settings->tcp_max_lifespan.value;
    config->read_buffer_size = settings->receive_buffer_size.value;
    config->udp_buffer_size = settings->udp_buffer_size.value;
    config->buffer_size_limit = settings->buffer_size_limit.value;
    config->max_buffer_retries = settings->max_buffer_retries.value;
    config->buffer_backoff_ms = settings->buffer_backoff_ms.value;
    config->buffer_backoff_max_ms = settings->buffer_backoff_max_ms.value;
    config->max_message_size = settings->max_message_size.value;
    config->batch_size = settings->batch_size.value;
    config->batch_timeout_ms = settings->batch_timeout_ms.value;
    config->max_batch_pending = settings->max_batch_pending.value;

    return config;
}

void Syslog::validate(const ContextPtr & context) const
{
    validateSettings(settings, false, context);
    validateTargetStream();
    checkPortAvailability();
}

void Syslog::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool /*change_settings*/, const ContextPtr & /*context*/) const
{
    /// Require target stream
    if (new_settings->target_stream.value.empty())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "A target stream is required for syslog external stream");

    /// Require at least one port
    if (new_settings->udp_port.value == 0 && new_settings->tcp_port.value == 0)
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER, "At least one of udp_port or tcp_port is required for syslog external stream");

    /// Validate port ranges
    if (new_settings->udp_port.value >= 65535)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "UDP port {} is invalid, must be less than 65535", new_settings->udp_port.value);

    if (new_settings->tcp_port.value >= 65535)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "TCP port {} is invalid, must be less than 65535", new_settings->tcp_port.value);

    if (new_settings->stats_interval_ms.value > static_cast<UInt64>(std::numeric_limits<int32_t>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "stats_interval_ms is too large: {}", new_settings->stats_interval_ms.value);

    /// TLS requires TCP
    const bool tls_fields_set = !new_settings->ssl_cert_file.value.empty() || !new_settings->ssl_key_file.value.empty()
        || !new_settings->ssl_ca_cert_file.value.empty() || !new_settings->ssl_key_passphrase.value.empty();
    /// Check if user explicitly changed TLS options (use .changed to avoid false positives from defaults)
    const bool tls_options_set = new_settings->ssl_require_client_auth.changed || new_settings->ssl_min_tls_version.changed
        || new_settings->ssl_max_tls_version.changed
        || (new_settings->ssl_client_common_name_regex.changed && new_settings->ssl_client_common_name_regex.value != ".*")
        || new_settings->ssl_validate_client_cert.changed || new_settings->ssl_handshake_timeout_ms.changed;
    const bool tls_configured = tls_fields_set || tls_options_set;

    if (tls_configured)
    {
#if !USE_SSL
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS is disabled because Poco library was built without NetSSL support");
#else
        if (new_settings->tcp_port.value == 0)
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "TLS settings require tcp_port to be configured");

        if (new_settings->ssl_cert_file.value.empty() || new_settings->ssl_key_file.value.empty())
            throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "Both ssl_cert_file and ssl_key_file are required when enabling TLS");

        auto min_version = parseTLSVersion(new_settings->ssl_min_tls_version.value);
        auto max_version = parseTLSVersion(new_settings->ssl_max_tls_version.value);
        if (min_version && max_version && *min_version > *max_version)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "ssl_min_tls_version '{}' is greater than ssl_max_tls_version '{}'",
                new_settings->ssl_min_tls_version.value,
                new_settings->ssl_max_tls_version.value);

        if (new_settings->ssl_require_client_auth.value && new_settings->ssl_validate_client_cert.value && new_settings->ssl_ca_cert_file.value.empty()
            && !new_settings->skip_ssl_cert_check.value && !new_settings->ssl_use_system_ca.value)
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "ssl_ca_cert_file is required when ssl_require_client_auth=1 and ssl_validate_client_cert=1 for syslog TLS "
                "(unless ssl_use_system_ca=1)");
        }

        if (!new_settings->ssl_client_common_name_regex.value.empty())
        {
            re2::RE2 cn_regex(new_settings->ssl_client_common_name_regex.value);
            if (!cn_regex.ok())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid ssl_client_common_name_regex: {}", cn_regex.error());
        }

        if (new_settings->ssl_client_common_name_regex.changed && new_settings->ssl_client_common_name_regex.value != ".*"
            && !new_settings->ssl_require_client_auth.value)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "ssl_client_common_name_regex requires ssl_require_client_auth=1 for syslog TLS");
        }

        if (new_settings->ssl_require_client_auth.value && (!new_settings->ssl_validate_client_cert.value || new_settings->skip_ssl_cert_check.value))
        {
            LOG_WARNING(
                StorageExternalStreamImpl::logger,
                "Syslog TLS configured with ssl_require_client_auth=1 but ssl_validate_client_cert=0 (or skip_ssl_cert_check=1); "
                "client certificates will not be CA-validated");
        }
#endif
    }

    /// Validate IP allowlist regex
    if (!new_settings->ip_allowlist_regex.value.empty())
    {
        re2::RE2 test_regex(new_settings->ip_allowlist_regex.value);
        if (!test_regex.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid ip_allowlist_regex: {}", test_regex.error());
    }
    if (!new_settings->ip_denylist_regex.value.empty())
    {
        re2::RE2 test_regex(new_settings->ip_denylist_regex.value);
        if (!test_regex.ok())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid ip_denylist_regex: {}", test_regex.error());
    }

    if (new_settings->batch_size.value == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "batch_size must be greater than 0");
}

void Syslog::applySyslogDefaults()
{
    /// Default to Cribl parity: listen on both UDP/TCP 9514 when neither port is explicitly configured.
    /// If either port is explicitly configured, keep the other disabled unless explicitly set.
    if (!settings->tcp_port.changed && !settings->udp_port.changed)
    {
        settings->tcp_port = 9514;
        settings->udp_port = 9514;
    }
    else
    {
        if (!settings->tcp_port.changed)
            settings->tcp_port = 0;
        if (!settings->udp_port.changed)
            settings->udp_port = 0;
    }

    /// Use syslog defaults when shared knobs are not set
    if (!settings->max_tcp_connections.changed)
        settings->max_tcp_connections = 1000;

    if (!settings->batch_timeout_ms.changed)
        settings->batch_timeout_ms = 200;

    if (!settings->receive_buffer_size.changed)
        settings->receive_buffer_size = 4 * 1024 * 1024;
}

void Syslog::validateTargetStream() const
{
    auto target_id = parseStreamName(settings->target_stream.value, global_context);

    auto target = DatabaseCatalog::instance().tryGetTable(target_id, global_context);
    if (!target)
        throw Exception(ErrorCodes::UNKNOWN_STREAM, "Target stream {}.{} doesn't exist for syslog external stream", target_id.database_name, target_id.table_name);

    auto target_columns = target->getInMemoryMetadataPtr()->getColumns();

    /// Check required columns
    std::vector<String> missing_columns;
    for (const auto & req : REQUIRED_COLUMNS)
    {
        if (!target_columns.hasPhysical(req.name))
        {
            missing_columns.push_back(req.name);
            continue;
        }

        auto col = target_columns.getPhysical(req.name);
        if (!req.type_checker(col.type))
            throw Exception(
                ErrorCodes::TYPE_MISMATCH,
                "Target stream {}.{} column '{}' has incorrect type '{}' for syslog external stream",
                target_id.database_name,
                target_id.table_name,
                req.name,
                col.type->getName());
    }

    if (!missing_columns.empty())
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "Target stream {}.{} is missing required columns: {} for syslog external stream",
            target_id.database_name,
            target_id.table_name,
            fmt::join(missing_columns, ", "));

    /// Check optional columns if present
    for (const auto & opt : OPTIONAL_COLUMNS)
    {
        if (target_columns.hasPhysical(opt.name))
        {
            auto col = target_columns.getPhysical(opt.name);
            if (!opt.type_checker(col.type))
                throw Exception(
                    ErrorCodes::TYPE_MISMATCH,
                    "Target stream {}.{} optional column '{}' has incorrect type '{}' for syslog external stream",
                    target_id.database_name,
                    target_id.table_name,
                    opt.name,
                    col.type->getName());
        }
    }
}

void Syslog::checkPortAvailability() const
{
    /// Check UDP port availability
    if (settings->udp_port.value > 0)
    {
        if (!global_context->isExternalServerPortAvailable(static_cast<UInt16>(settings->udp_port.value), /*is_udp=*/true))
            throw Exception(
                ErrorCodes::NETWORK_ERROR, "UDP port {} is already in use by another external stream", settings->udp_port.value);
    }

    /// Check TCP port availability
    if (settings->tcp_port.value > 0)
    {
        if (!global_context->isExternalServerPortAvailable(static_cast<UInt16>(settings->tcp_port.value), /*is_udp=*/false))
            throw Exception(
                ErrorCodes::TCP_PORT_IS_NOT_AVAILABLE,
                "TCP port {} is already in use by another external stream",
                settings->tcp_port.value);
    }
}

void Syslog::registerPorts()
{
    if (settings->udp_port.value > 0)
        global_context->registerExternalServerPort(static_cast<UInt16>(settings->udp_port.value), /*is_udp=*/true);

    if (settings->tcp_port.value > 0)
        global_context->registerExternalServerPort(static_cast<UInt16>(settings->tcp_port.value), /*is_udp=*/false);
}

void Syslog::deregisterPorts()
{
    if (settings->udp_port.value > 0)
        global_context->deregisterExternalServerPort(static_cast<UInt16>(settings->udp_port.value), /*is_udp=*/true);

    if (settings->tcp_port.value > 0)
        global_context->deregisterExternalServerPort(static_cast<UInt16>(settings->tcp_port.value), /*is_udp=*/false);
}

void Syslog::startup()
{
    StorageExternalStreamImpl::startup();

    checkPortAvailability();

    bool udp_started = false;
    bool ports_registered = false;

    try
    {
        event_sink->start();

        if (syslog_config->udp_port > 0)
        {
            startUDPListener();
            udp_started = true;
        }

        if (syslog_config->tcp_port > 0)
            startTCPListener();

        registerPorts();
        ports_registered = true;

        startStatsLogging();
    }
    catch (...)
    {
        stopStatsLogging();

        if (udp_started && udp_listener)
        {
            udp_listener->stop();
            udp_listener.reset();
        }

        if (tcp_server)
            tcp_server->stop();

        if (ports_registered)
            deregisterPorts();

        if (event_sink)
            event_sink->shutdown();

        throw;
    }

    LOG_INFO(StorageExternalStreamImpl::logger, "Syslog external stream started: udp_port={} tcp_port={}", syslog_config->udp_port, syslog_config->tcp_port);
}

void Syslog::shutdown(bool dropping)
{
    if (is_shutdown.test_and_set())
        return;

    stopStatsLogging();

    if (udp_listener)
    {
        udp_listener->stop();
        udp_listener.reset();
    }

    if (tcp_server)
        tcp_server->stop();

    if (tcp_server_pool)
        tcp_server_pool->joinAll();

    tcp_server.reset();
    tcp_server_pool.reset();

    if (event_sink)
        event_sink->shutdown();

    if (dropping)
        deregisterPorts();

    LOG_INFO(StorageExternalStreamImpl::logger, "Syslog external stream shutdown complete");
}

void Syslog::startStatsLogging()
{
    stopStatsLogging();

    if (settings->stats_interval_ms.value == 0)
        return;

    const UInt64 interval_ms = settings->stats_interval_ms.value;
    if (interval_ms > static_cast<UInt64>(std::numeric_limits<int32_t>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "stats_interval_ms is too large: {}", interval_ms);

    stats_timer_task = global_context->getTimerService().add(
        static_cast<int64_t>(interval_ms),
        [weak_self = std::weak_ptr<Syslog>(std::static_pointer_cast<Syslog>(shared_from_this()))] {
            auto locked = weak_self.lock();
            if (!locked || locked->is_shutdown.test())
                return;
            locked->logStats();
        },
        /*repeat=*/true);

    if (!stats_timer_task)
        LOG_ERROR(StorageExternalStreamImpl::logger, "Failed to schedule syslog stats timer, stats logging disabled");
}

void Syslog::stopStatsLogging()
{
    if (stats_timer_task)
    {
        stats_timer_task->cancel();
        stats_timer_task.reset();
    }
}

void Syslog::logStats()
{
    const int64_t now_ms = MonotonicMilliseconds::now();
    const int64_t last_ms = counter->getMetricTime(/*reset=*/true);
    const int64_t elapsed_ms = (last_ms > 0 && last_ms <= now_ms) ? (now_ms - last_ms) : 0;

    const UInt64 received = counter->messagesReceived(/*reset=*/true);
    const UInt64 dropped = counter->messagesDropped(/*reset=*/true);
    const UInt64 parse_errors = counter->parseErrors(/*reset=*/true);

    const UInt64 read_bytes = counter->readBytes(/*reset=*/true);
    const UInt64 inserted_rows = counter->readRows(/*reset=*/true);
    const UInt64 insert_failed_rows = counter->readFailed(/*reset=*/true);
    const UInt64 batch_flushes = counter->batchFlushes(/*reset=*/true);
    const UInt64 retry_queue_depth = counter->retryQueueDepth();

    const UInt64 since_start_received_value = since_start_received.fetch_add(received, std::memory_order_relaxed) + received;
    const UInt64 since_start_dropped_value = since_start_dropped.fetch_add(dropped, std::memory_order_relaxed) + dropped;
    const UInt64 since_start_parse_errors_value
        = since_start_parse_errors.fetch_add(parse_errors, std::memory_order_relaxed) + parse_errors;
    const UInt64 since_start_read_bytes_value = since_start_read_bytes.fetch_add(read_bytes, std::memory_order_relaxed) + read_bytes;
    const UInt64 since_start_inserted_rows_value
        = since_start_inserted_rows.fetch_add(inserted_rows, std::memory_order_relaxed) + inserted_rows;
    const UInt64 since_start_insert_failed_rows_value
        = since_start_insert_failed_rows.fetch_add(insert_failed_rows, std::memory_order_relaxed) + insert_failed_rows;
    const UInt64 since_start_batch_flushes_value
        = since_start_batch_flushes.fetch_add(batch_flushes, std::memory_order_relaxed) + batch_flushes;

    const double elapsed_seconds = elapsed_ms > 0 ? static_cast<double>(elapsed_ms) / 1000.0 : 0.0;
    const double recv_rps = elapsed_seconds > 0 ? static_cast<double>(received) / elapsed_seconds : 0.0;
    const double drop_rps = elapsed_seconds > 0 ? static_cast<double>(dropped) / elapsed_seconds : 0.0;
    const double mbps = elapsed_seconds > 0 ? (static_cast<double>(read_bytes) / elapsed_seconds) / (1024.0 * 1024.0) : 0.0;

    LOG_INFO(
        StorageExternalStreamImpl::logger,
        "Syslog stats: interval_ms={} received={} dropped={} parse_errors={} read_bytes={} inserted_rows={} insert_failed_rows={} "
        "batch_flushes={} retry_queue_depth={} since_start_received={} since_start_dropped={} since_start_parse_errors={} "
        "since_start_read_bytes={} since_start_inserted_rows={} since_start_insert_failed_rows={} since_start_batch_flushes={} "
        "recv_rps={:.2f} drop_rps={:.2f} mbps={:.2f}",
        elapsed_ms > 0 ? elapsed_ms : settings->stats_interval_ms.value,
        received,
        dropped,
        parse_errors,
        read_bytes,
        inserted_rows,
        insert_failed_rows,
        batch_flushes,
        retry_queue_depth,
        since_start_received_value,
        since_start_dropped_value,
        since_start_parse_errors_value,
        since_start_read_bytes_value,
        since_start_inserted_rows_value,
        since_start_insert_failed_rows_value,
        since_start_batch_flushes_value,
        recv_rps,
        drop_rps,
        mbps);
}

void Syslog::startUDPListener()
{
    LOG_INFO(StorageExternalStreamImpl::logger, "Starting UDP listener on host={} port={}", syslog_config->listen_host, syslog_config->udp_port);

    try
    {
        udp_listener = std::make_unique<DB::Syslog::SyslogUDPListener>(
            syslog_config->listen_host, syslog_config->udp_port, syslog_config, syslog_handler, StorageExternalStreamImpl::logger);

        udp_listener->start();

        LOG_INFO(StorageExternalStreamImpl::logger, "UDP listener started on host={} port={}", syslog_config->listen_host, syslog_config->udp_port);
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Failed to start UDP listener on [{}]:{}, reason: {}",
            syslog_config->listen_host,
            syslog_config->udp_port,
            e.displayText());

        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "Failed to start UDP listener on [{}]:{}, reason: {}",
            syslog_config->listen_host,
            syslog_config->udp_port,
            e.displayText());
    }
}

void Syslog::startTCPListener()
{
    tcp_server_pool = std::make_unique<Poco::ThreadPool>(3, static_cast<int>(syslog_config->max_tcp_connections));

    const bool use_tls = tlsEnabled();

    try
    {
        if (use_tls)
        {
#if USE_SSL
            Poco::Net::Context::Params params;
            if (syslog_config->tls_key_passphrase.empty())
            {
                params.privateKeyFile = syslog_config->tls_key_file;
                params.certificateFile = syslog_config->tls_cert_file;
            }
            params.caLocation = syslog_config->tls_ca_cert_file;
            params.verificationMode
                = syslog_config->tls_require_client_auth ? Poco::Net::Context::VERIFY_STRICT : Poco::Net::Context::VERIFY_NONE;
            params.loadDefaultCAs = syslog_config->tls_use_system_ca;
            Poco::Net::Context::Ptr tls_context = new Poco::Net::Context(Poco::Net::Context::SERVER_USE, params);

            if (!syslog_config->tls_key_passphrase.empty())
            {
                auto certs = Poco::Crypto::X509Certificate::readPEM(syslog_config->tls_cert_file);
                if (certs.empty())
                    throw Exception(
                        ErrorCodes::INVALID_CONFIG_PARAMETER, "Failed to load ssl_cert_file '{}'", syslog_config->tls_cert_file);

                tls_context->useCertificate(certs.front());
                for (size_t i = 1; i < certs.size(); ++i)
                    tls_context->addChainCertificate(certs[i]);

                Poco::Crypto::RSAKey private_key("", syslog_config->tls_key_file, syslog_config->tls_key_passphrase);
                tls_context->usePrivateKey(private_key);
            }

            SSL_CTX * raw_ctx = tls_context->sslContext();
            if (syslog_config->tls_require_client_auth)
            {
                auto verify_callback = syslog_config->tls_validate_client_cert ? nullptr : &relaxedClientCertificateVerifier;
                SSL_CTX_set_verify(raw_ctx, SSL_VERIFY_PEER | SSL_VERIFY_FAIL_IF_NO_PEER_CERT, verify_callback);
            }

#if defined(SSL_CTX_set_min_proto_version)
            if (syslog_config->tls_min_version_value)
            {
                if (!SSL_CTX_set_min_proto_version(raw_ctx, *syslog_config->tls_min_version_value))
                    throw Exception(
                        ErrorCodes::INVALID_CONFIG_PARAMETER, "Failed to set ssl_min_tls_version to {}", syslog_config->tls_min_version);
            }
#else
            if (syslog_config->tls_min_version_value)
                LOG_WARNING(StorageExternalStreamImpl::logger, "ssl_min_tls_version is set but not supported by this OpenSSL build");
#endif

#if defined(SSL_CTX_set_max_proto_version)
            if (syslog_config->tls_max_version_value)
            {
                if (!SSL_CTX_set_max_proto_version(raw_ctx, *syslog_config->tls_max_version_value))
                    throw Exception(
                        ErrorCodes::INVALID_CONFIG_PARAMETER, "Failed to set ssl_max_tls_version to {}", syslog_config->tls_max_version);
            }
#else
            if (syslog_config->tls_max_version_value)
                LOG_WARNING(StorageExternalStreamImpl::logger, "ssl_max_tls_version is set but not supported by this OpenSSL build");
#endif

            Poco::Net::SecureServerSocket socket(tls_context);
            auto address = socketBindListen(
                socket,
                syslog_config->listen_host,
                syslog_config->tcp_port,
                /*listen_backlog=*/4096,
                /*listen_reuse_port=*/false,
                /*secure=*/true,
                StorageExternalStreamImpl::logger.get());

            if (syslog_config->tcp_idle_timeout > 0)
            {
                Poco::Timespan timeout(syslog_config->tcp_idle_timeout, 0);
                socket.setReceiveTimeout(timeout);
                socket.setSendTimeout(timeout);
            }

            tcp_server = std::make_unique<ProtocolServerAdapter>(
                syslog_config->listen_host,
                "syslog-tcp-s",
                "Syslog TCP protocol (secure): " + address.toString(),
                std::make_unique<TCPServer>(
                    new DB::Syslog::SyslogTCPHandlerFactory(*this, /*secure=*/true, syslog_config, syslog_handler),
                    *tcp_server_pool,
                    socket,
                    new Poco::Net::TCPServerParams));
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "TLS is disabled because Poco library was built without NetSSL support");
#endif
        }
        else
        {
            Poco::Net::ServerSocket socket;
            auto address = socketBindListen(
                socket,
                syslog_config->listen_host,
                syslog_config->tcp_port,
                /*listen_backlog=*/4096,
                /*listen_reuse_port=*/false,
                /*secure=*/false,
                StorageExternalStreamImpl::logger.get());

            if (syslog_config->tcp_idle_timeout > 0)
            {
                Poco::Timespan timeout(syslog_config->tcp_idle_timeout, 0);
                socket.setReceiveTimeout(timeout);
                socket.setSendTimeout(timeout);
            }

            tcp_server = std::make_unique<ProtocolServerAdapter>(
                syslog_config->listen_host,
                "syslog-tcp",
                "Syslog TCP protocol: " + address.toString(),
                std::make_unique<TCPServer>(
                    new DB::Syslog::SyslogTCPHandlerFactory(*this, /*secure=*/false, syslog_config, syslog_handler),
                    *tcp_server_pool,
                    socket,
                    new Poco::Net::TCPServerParams));
        }

        tcp_server->start();

        LOG_INFO(
            StorageExternalStreamImpl::logger,
            "Syslog TCP server listening on host={} tcp_port={} tls={}",
            syslog_config->listen_host,
            syslog_config->tcp_port,
            use_tls);
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Syslog TCP server failed to start on [{}]:{}, reason: {}",
            syslog_config->listen_host,
            syslog_config->tcp_port,
            e.displayText());

        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "Syslog TCP server failed to start on [{}]:{}, reason: {}",
            syslog_config->listen_host,
            syslog_config->tcp_port,
            e.displayText());
    }
}

void Syslog::ingestMessage(DB::Syslog::ParsedMessage && msg, const String & source_ip, UInt16 source_port, bool is_udp)
{
    event_sink->ingest(std::move(msg), source_ip, source_port, is_udp);
}

bool Syslog::isIPAllowed(const String & ip) const
{
    if (syslog_handler)
        return syslog_handler->isIPAllowed(ip);
    return !access_filter || access_filter->isAllowed(ip);
}

bool Syslog::isIPDenied(const String & ip) const
{
    if (syslog_handler)
        return syslog_handler->isIPDenied(ip);
    return access_filter && access_filter->isDenied(ip);
}

bool Syslog::tlsEnabled() const
{
    return !syslog_config->tls_cert_file.empty() && !syslog_config->tls_key_file.empty();
}

bool Syslog::tryAcquireConnection(const String & ip)
{
    if (syslog_handler)
        return syslog_handler->tryAcquireConnection(ip);
    return true;
}

void Syslog::releaseConnection(const String & ip)
{
    if (syslog_handler)
        syslog_handler->releaseConnection(ip);
}
}

}
