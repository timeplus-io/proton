#include <Storages/ExternalStream/Netflow/Netflow.h>
#include <Storages/ExternalStream/Netflow/NetflowAccessFilter.h>

#include <Cluster/Common/TimeWheel/TimerService.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <ExternalProtocols/Netflow/EventSink.h>
#include <ExternalProtocols/Netflow/NetflowHandler.h>
#include <ExternalProtocols/Netflow/NetflowTypes.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Server/Common.h>
#include <Common/logger_useful.h>

#include <boost/algorithm/string.hpp>
#include <Common/re2.h>

#include <functional>
#include <limits>
#include <fmt/ranges.h>

namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_CONFIG_PARAMETER;
extern const int NETWORK_ERROR;
extern const int NO_SUCH_COLUMN_IN_STREAM;
extern const int TYPE_MISMATCH;
extern const int UNKNOWN_STREAM;
extern const int BAD_ARGUMENTS;
}

namespace ExternalStream
{

namespace
{

class DummyLayeredConfiguration final : public Poco::Util::LayeredConfiguration
{
public:
    ~DummyLayeredConfiguration() override = default;
};

struct RequiredColumn
{
    const char * name;
    std::function<bool(const DataTypePtr &)> type_checker;
};

const std::vector<RequiredColumn> REQUIRED_COLUMNS = {
    {"_time", [](const DataTypePtr & type) { return isDateTime64(type); }},
    {"src_ip", [](const DataTypePtr & type) { return isString(type); }},
    {"dst_ip", [](const DataTypePtr & type) { return isString(type); }},
    {"src_port", [](const DataTypePtr & type) { return isUInt16(type) || isUInt32(type); }},
    {"dst_port", [](const DataTypePtr & type) { return isUInt16(type) || isUInt32(type); }},
    {"protocol", [](const DataTypePtr & type) { return isUInt8(type); }},
    {"bytes", [](const DataTypePtr & type) { return isUInt64(type) || isInt64(type); }},
    {"packets", [](const DataTypePtr & type) { return isUInt64(type) || isInt64(type); }},
};

const std::vector<RequiredColumn> OPTIONAL_COLUMNS = {
    {"start_time", [](const DataTypePtr & type) { return isDateTime64(type); }},
    {"end_time", [](const DataTypePtr & type) { return isDateTime64(type); }},
    {"duration_ms", [](const DataTypePtr & type) { return isUInt64(type) || isInt64(type); }},
    {"ip_version", [](const DataTypePtr & type) { return isUInt8(type); }},
    {"tcp_flags", [](const DataTypePtr & type) { return isUInt8(type); }},
    {"src_vlan", [](const DataTypePtr & type) { return isUInt16(type) || isUInt32(type); }},
    {"dst_vlan", [](const DataTypePtr & type) { return isUInt16(type) || isUInt32(type); }},
    {"tos", [](const DataTypePtr & type) { return isUInt8(type); }},
    {"src_as", [](const DataTypePtr & type) { return isUInt32(type) || isUInt64(type); }},
    {"dst_as", [](const DataTypePtr & type) { return isUInt32(type) || isUInt64(type); }},
    {"next_hop", [](const DataTypePtr & type) { return isString(type); }},
    {"input_if_index", [](const DataTypePtr & type) { return isUInt32(type) || isUInt64(type); }},
    {"output_if_index", [](const DataTypePtr & type) { return isUInt32(type) || isUInt64(type); }},
    {"version", [](const DataTypePtr & type) { return isUInt16(type) || isUInt32(type); }},
    {"__srcIpPort", [](const DataTypePtr & type) { return isString(type); }},
    {"__netflowFail", [](const DataTypePtr & type) { return isBool(type) || isUInt8(type); }},
    {"__netflowRaw", [](const DataTypePtr & type) { return isString(type); }},
    {"_tp_time", [](const DataTypePtr & type) { return isDateTime64(type); }},
    {"fields",
     [](const DataTypePtr & type) {
         if (!isMap(type))
             return false;
         const auto * map_type = static_cast<const DataTypeMap *>(type.get());
         return isString(map_type->getKeyType()) && isString(map_type->getValueType());
     }},
};

}

Netflow::Netflow(
    StorageID storage_id,
    StorageInMemoryMetadata metadata,
    std::unique_ptr<ExternalStreamSettings> settings_,
    bool /*attach*/,
    ContextPtr context_)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(metadata), std::move(settings_), context_)
    , counter(std::make_shared<ExternalStreamCounter>())
{
    global_context = context_->getGlobalContext();

    applyNetflowDefaults();

    netflow_config = buildNetflowConfig();
    access_filter = std::make_shared<DB::Netflow::NetflowAccessFilter>(*netflow_config);
    template_cache = std::make_shared<DB::Netflow::TemplateCache>(
        netflow_config->template_cache_minutes,
        netflow_config->template_cache_max_entries,
        netflow_config->template_cache_max_entries_per_exporter);

    auto target_id = parseStreamName(settings->target_stream.value, global_context);
    target_storage = DatabaseCatalog::instance().getTable(target_id, global_context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr();
    target_header = target_metadata->getSampleBlock();

    event_sink = std::make_shared<DB::Netflow::EventSink>(netflow_config, target_storage, global_context, counter, StorageExternalStreamImpl::logger);

    netflow_handler = std::make_shared<DB::Netflow::NetflowHandler>(
        netflow_config,
        counter,
        access_filter,
        template_cache,
        [this](DB::Netflow::FlowRecord && record) { event_sink->ingest(std::move(record)); },
        StorageExternalStreamImpl::logger);

    if (getInMemoryMetadataPtr()->getColumns().empty())
    {
        auto metadata_ = getInMemoryMetadata();
        metadata_.setColumns(target_metadata->getColumns());
        setInMemoryMetadata(metadata_);
    }
}

Netflow::~Netflow()
{
    shutdown(/*dropping=*/false);
}

Poco::Util::LayeredConfiguration & Netflow::config() const
{
    static DummyLayeredConfiguration dummy;
    return dummy;
}


DB::Netflow::NetflowInputConfigPtr Netflow::buildNetflowConfig() const
{
    auto config = std::make_shared<DB::Netflow::NetflowInputConfig>();

    auto target_id = parseStreamName(settings->target_stream.value, global_context);
    config->target_stream_db = target_id.database_name;
    config->target_stream = target_id.table_name;

    config->listen_host = settings->listen_host.value;
    config->udp_port = static_cast<UInt16>(settings->udp_port.value);
    config->udp_buffer_size = settings->udp_buffer_size.value;
    config->enable_v5 = settings->enable_v5.value;
    config->enable_v9 = settings->enable_v9.value;
    config->enable_ipfix = settings->enable_ipfix.value;
    config->template_cache_minutes = settings->template_cache_minutes.value;
    config->template_cache_max_entries = settings->template_cache_max_entries.value;
    config->template_cache_max_entries_per_exporter = settings->template_cache_max_entries_per_exporter.value;
    config->ip_allowlist_regex = settings->ip_allowlist_regex.value;
    config->ip_denylist_regex = settings->ip_denylist_regex.value;
    config->emit_raw = settings->emit_raw.value;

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

    config->batch_size = settings->batch_size.value;
    config->batch_timeout_ms = settings->batch_timeout_ms.value;
    config->buffer_size_limit = settings->buffer_size_limit.value;
    config->max_buffer_retries = settings->max_buffer_retries.value;
    config->buffer_backoff_ms = settings->buffer_backoff_ms.value;
    config->buffer_backoff_max_ms = settings->buffer_backoff_max_ms.value;
    config->max_message_size = settings->max_message_size.value;
    config->max_batch_pending = settings->max_batch_pending.value;
    config->stats_interval_ms = settings->stats_interval_ms.value;

    return config;
}

void Netflow::applyNetflowDefaults()
{
    if (!settings->udp_port.changed)
        settings->udp_port = 2055;

    if (!settings->max_message_size.changed)
        settings->max_message_size = 65535;
}

void Netflow::validate(const ContextPtr & context) const
{
    validateSettings(settings, false, context);
    validateTargetStream();
    checkPortAvailability();
}

void Netflow::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool /*change_settings*/, const ContextPtr & /*context*/) const
{
    if (new_settings->target_stream.value.empty())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "A target stream is required for netflow external stream");

    if (new_settings->udp_port.value == 0 || new_settings->udp_port.value >= std::numeric_limits<UInt16>::max())
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "UDP port {} is invalid for netflow external stream. Please make sure it is between 1 and 65534",
            new_settings->udp_port.value);

    if (!new_settings->enable_v5.value && !new_settings->enable_v9.value && !new_settings->enable_ipfix.value)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "At least one NetFlow/IPFIX version must be enabled");

    if ((new_settings->enable_v9.value || new_settings->enable_ipfix.value) && new_settings->template_cache_minutes.value == 0)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "template_cache_minutes must be greater than 0 when v9 or IPFIX is enabled");

    /// A total limit of 0 would leave the cache unbounded: attacker-controlled UDP
    /// source IPs can always create new template keys. The per-exporter limit is
    /// optional (0 = unlimited) because the total limit still bounds memory.
    if ((new_settings->enable_v9.value || new_settings->enable_ipfix.value) && new_settings->template_cache_max_entries.value == 0)
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER, "template_cache_max_entries must be greater than 0 when v9 or IPFIX is enabled");

    if (new_settings->max_message_size.value == 0 || new_settings->max_message_size.value > 65535)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER, "max_message_size must be between 1 and 65535 for netflow external stream");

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

void Netflow::validateTargetStream() const
{
    auto target_id = parseStreamName(settings->target_stream.value, global_context);

    auto target = DatabaseCatalog::instance().tryGetTable(target_id, global_context);
    if (!target)
        throw Exception(ErrorCodes::UNKNOWN_STREAM, "Target stream {}.{} doesn't exist for netflow external stream", target_id.database_name, target_id.table_name);

    auto target_columns = target->getInMemoryMetadataPtr()->getColumns();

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
                "Target stream {}.{} column '{}' has incorrect type '{}' for netflow external stream",
                target_id.database_name,
                target_id.table_name,
                req.name,
                col.type->getName());
    }

    if (!missing_columns.empty())
        throw Exception(
            ErrorCodes::NO_SUCH_COLUMN_IN_STREAM,
            "Target stream {}.{} is missing required columns: {} for netflow external stream",
            target_id.database_name,
            target_id.table_name,
            fmt::join(missing_columns, ", "));

    for (const auto & opt : OPTIONAL_COLUMNS)
    {
        if (target_columns.hasPhysical(opt.name))
        {
            auto col = target_columns.getPhysical(opt.name);
            if (!opt.type_checker(col.type))
                throw Exception(
                    ErrorCodes::TYPE_MISMATCH,
                    "Target stream {}.{} optional column '{}' has incorrect type '{}' for netflow external stream",
                    target_id.database_name,
                    target_id.table_name,
                    opt.name,
                    col.type->getName());
        }
    }
}

void Netflow::checkPortAvailability() const
{
    if (!global_context->isExternalServerPortAvailable(static_cast<UInt16>(settings->udp_port.value), /*is_udp=*/true))
        throw Exception(ErrorCodes::NETWORK_ERROR, "UDP port {} is already in use by another external stream", settings->udp_port.value);
}

void Netflow::registerPorts()
{
    global_context->registerExternalServerPort(static_cast<UInt16>(settings->udp_port.value), /*is_udp=*/true);
}

void Netflow::deregisterPorts()
{
    global_context->deregisterExternalServerPort(static_cast<UInt16>(settings->udp_port.value), /*is_udp=*/true);
}

void Netflow::startup()
{
    StorageExternalStreamImpl::startup();

    checkPortAvailability();

    bool udp_started = false;
    bool ports_registered = false;

    try
    {
        event_sink->start();

        startUDPListener();
        udp_started = true;

        registerPorts();
        ports_registered = true;

        startStatsLogging();
        startTemplateCleanup();
    }
    catch (...)
    {
        stopStatsLogging();

        if (udp_started && udp_listener)
        {
            udp_listener->stop();
            udp_listener.reset();
        }

        if (ports_registered)
            deregisterPorts();

        if (event_sink)
            event_sink->shutdown();

        throw;
    }

    LOG_INFO(StorageExternalStreamImpl::logger, "Netflow external stream started: udp_port={}", netflow_config->udp_port);
}

void Netflow::shutdown(bool dropping)
{
    if (is_shutdown.test_and_set())
        return;

    stopStatsLogging();
    stopTemplateCleanup();

    if (udp_listener)
    {
        udp_listener->stop();
        udp_listener.reset();
    }

    if (event_sink)
        event_sink->shutdown();

    if (dropping)
        deregisterPorts();

    LOG_INFO(StorageExternalStreamImpl::logger, "Netflow external stream shutdown complete");
}

void Netflow::startStatsLogging()
{
    stopStatsLogging();

    if (settings->stats_interval_ms.value == 0)
        return;

    const UInt64 interval_ms = settings->stats_interval_ms.value;
    if (interval_ms > static_cast<UInt64>(std::numeric_limits<int32_t>::max()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "stats_interval_ms is too large: {}", interval_ms);

    stats_timer_task = global_context->getTimerService().add(
        static_cast<int64_t>(interval_ms),
        [weak_self = std::weak_ptr<Netflow>(std::static_pointer_cast<Netflow>(shared_from_this()))] {
            auto locked = weak_self.lock();
            if (!locked || locked->is_shutdown.test())
                return;
            locked->logStats();
        },
        /*repeat=*/true);

    if (!stats_timer_task)
        LOG_ERROR(StorageExternalStreamImpl::logger, "Failed to schedule netflow stats timer, stats logging disabled");
}

void Netflow::stopStatsLogging()
{
    if (stats_timer_task)
    {
        stats_timer_task->cancel();
        stats_timer_task.reset();
    }
}

void Netflow::logStats()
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

    /// Get template cache metrics
    auto tmpl_metrics = template_cache ? template_cache->getMetrics(/*reset=*/true) : DB::Netflow::TemplateCacheMetrics{};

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
        "Netflow stats: interval_ms={} received={} dropped={} parse_errors={} read_bytes={} inserted_rows={} insert_failed_rows={} "
        "batch_flushes={} retry_queue_depth={} since_start_received={} since_start_dropped={} since_start_parse_errors={} "
        "since_start_read_bytes={} since_start_inserted_rows={} since_start_insert_failed_rows={} since_start_batch_flushes={} "
        "recv_rps={:.2f} drop_rps={:.2f} mbps={:.2f} "
        "templates_received={} cache_hits={} cache_misses={} templates_expired={} templates_evicted={} template_cache_size={}",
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
        mbps,
        tmpl_metrics.templates_received,
        tmpl_metrics.cache_hits,
        tmpl_metrics.cache_misses,
        tmpl_metrics.templates_expired,
        tmpl_metrics.templates_evicted,
        tmpl_metrics.current_size);
}

void Netflow::startUDPListener()
{
    LOG_INFO(StorageExternalStreamImpl::logger, "Starting UDP listener on host={} port={}", netflow_config->listen_host, netflow_config->udp_port);

    try
    {
        udp_listener = std::make_unique<DB::Netflow::NetflowUDPListener>(
            netflow_config->listen_host, netflow_config->udp_port, netflow_config, netflow_handler, StorageExternalStreamImpl::logger);
        udp_listener->start();
        LOG_INFO(StorageExternalStreamImpl::logger, "UDP listener started on host={} port={}", netflow_config->listen_host, netflow_config->udp_port);
    }
    catch (const Poco::Exception & e)
    {
        LOG_ERROR(
            StorageExternalStreamImpl::logger,
            "Failed to start Netflow UDP listener on {}:{}: {}",
            netflow_config->listen_host,
            netflow_config->udp_port,
            e.displayText());
        throw;
    }
}


void Netflow::startTemplateCleanup()
{
    stopTemplateCleanup();

    /// Run cleanup every minute
    static constexpr int64_t CLEANUP_INTERVAL_MS = 60 * 1000;

    template_cleanup_task = global_context->getTimerService().add(
        CLEANUP_INTERVAL_MS,
        [weak_self = std::weak_ptr<Netflow>(std::static_pointer_cast<Netflow>(shared_from_this()))] {
            auto locked = weak_self.lock();
            if (!locked || locked->is_shutdown.test())
                return;

            if (locked->template_cache)
                locked->template_cache->cleanup();
        },
        /*repeat=*/true);

    if (!template_cleanup_task)
        LOG_ERROR(StorageExternalStreamImpl::logger, "Failed to schedule netflow template cleanup timer");
}

void Netflow::stopTemplateCleanup()
{
    if (template_cleanup_task)
    {
        template_cleanup_task->cancel();
        template_cleanup_task.reset();
    }
}
}

}
