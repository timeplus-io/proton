#include <Server/OpenTelemetry/Common.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/Session.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Storages/IStorage.h>
#include <Common/CurrentThread.h>
#include <Common/quoteString.h>

#include <Server/OpenTelemetry/opentelemetry/proto/collector/logs/v1/logs_service.pb.h>
#include <Server/OpenTelemetry/opentelemetry/proto/collector/metrics/v1/metrics_service.pb.h>
#include <Server/OpenTelemetry/opentelemetry/proto/collector/trace/v1/trace_service.pb.h>


namespace DB::OpenTelemetry
{

namespace
{

std::string toHexID(const std::string & id)
{
    std::string hex_id;
    hex_id.reserve(id.size() * 2);
    static const char * hex_chars = "0123456789abcdef";

    for (unsigned char c : id)
    {
        hex_id.push_back(hex_chars[c >> 4]);
        hex_id.push_back(hex_chars[c & 0x0F]);
    }

    return hex_id;
}

std::string anyValueToString(const opentelemetry::proto::common::v1::AnyValue & value, int depth = 0)
{
    if (value.has_string_value())
    {
        return depth > 0 ? quoteString(value.string_value()) : value.string_value();
    }
    else if (value.has_bool_value())
    {
        return value.bool_value() ? "true" : "false";
    }
    else if (value.has_int_value())
    {
        return std::to_string(value.int_value());
    }
    else if (value.has_double_value())
    {
        return std::to_string(value.double_value());
    }
    else if (value.has_bytes_value())
    {
        return value.bytes_value();
    }
    else if (value.has_array_value())
    {
        std::string result = "[";
        const auto & array = value.array_value();
        for (size_t i = 0; i < array.values_size(); ++i)
        {
            if (i > 0)
                result += ", ";
            result += anyValueToString(array.values(i), depth + 1);
        }
        result += "]";
        return result;
    }
    else if (value.has_kvlist_value())
    {
        std::string result = "{";
        const auto & kvlist = value.kvlist_value();
        for (size_t i = 0; i < kvlist.values_size(); ++i)
        {
            if (i > 0)
                result += ", ";
            result += fmt::format("{}: {}", quoteString(kvlist.values(i).key()), anyValueToString(kvlist.values(i).value(), depth + 1));
        }
        result += "}";
        return result;
    }
    else
    {
        return "";
    }
}

double toDouble(const auto & value)
{
    if (value.has_as_int())
        return static_cast<double>(value.as_int());
    return value.as_double();
}

void ingestBlock(Block block, const StorageID & storage_id, const ContextPtr & context)
{
    auto insert = std::make_unique<ASTInsertQuery>();
    insert->columns = std::make_shared<ASTExpressionList>(',');
    for (size_t i = 0; i < block.columns(); ++i)
        insert->columns->children.push_back(std::make_shared<ASTIdentifier>(block.getByPosition(i).name));
    insert->table_id = storage_id;

    InterpreterInsertQuery interpreter(ASTPtr(insert.release()), context);
    BlockIO io = interpreter.execute();

    PushingPipelineExecutor executor(io.pipeline);
    executor.start();
    executor.push(std::move(block));
    executor.finish();
}

} /// namespace

void ingestLogs(
    const opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest & request,
    const StorageID & storage_id,
    const Session & session)
{
    auto context = session.makeQueryContext();
    CurrentThread::QueryScope query_scope{context};

    auto target_storage = DatabaseCatalog::instance().getTable(storage_id, context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr();
    auto target_header = target_metadata->getSampleBlock();

    MutableColumns columns = target_header.cloneEmptyColumns();
    for (const auto & resource_logs : request.resource_logs())
    {
        std::string service_name;
        Map resource_attributes;
        resource_attributes.reserve(resource_logs.resource().attributes_size());
        for (const auto & res_attr : resource_logs.resource().attributes())
        {
            auto value = anyValueToString(res_attr.value());
            resource_attributes.push_back(Tuple{res_attr.key(), value});
            if (res_attr.key() == "service.name")
                service_name = std::move(value);
        }

        for (const auto & scope_logs : resource_logs.scope_logs())
        {
            Map scope_attributes;
            scope_attributes.reserve(scope_logs.scope().attributes_size());
            for (const auto & res_attr : scope_logs.scope().attributes())
            {
                auto value = anyValueToString(res_attr.value());
                scope_attributes.push_back(Tuple{res_attr.key(), value});
            }

            for (const auto & log_record : scope_logs.log_records())
            {
                for (size_t i = 0; i < target_header.columns(); ++i)
                {
                    const auto & col_name = target_header.getByPosition(i).name;
                    if (col_name == "_tp_time")
                        columns[i]->insert(Decimal64(log_record.time_unix_nano() / 1'000'000));
                    else if (col_name == "trace_id")
                        columns[i]->insert(toHexID(log_record.trace_id()));
                    else if (col_name == "span_id")
                        columns[i]->insert(toHexID(log_record.span_id()));
                    else if (col_name == "trace_flags")
                        columns[i]->insert(log_record.flags());
                    else if (col_name == "severity_text")
                        columns[i]->insert(log_record.severity_text());
                    else if (col_name == "severity_number")
                        columns[i]->insert(log_record.severity_number());
                    else if (col_name == "service_name")
                        columns[i]->insert(service_name);
                    else if (col_name == "body")
                        columns[i]->insert(anyValueToString(log_record.body()));
                    else if (col_name == "resource_schema_url")
                        columns[i]->insert(resource_logs.schema_url());
                    else if (col_name == "resource_attributes")
                        columns[i]->insert(resource_attributes);
                    else if (col_name == "scope_schema_url")
                        columns[i]->insert(scope_logs.schema_url());
                    else if (col_name == "scope_name")
                        columns[i]->insert(scope_logs.scope().name());
                    else if (col_name == "scope_version")
                        columns[i]->insert(scope_logs.scope().version());
                    else if (col_name == "scope_attributes")
                        columns[i]->insert(scope_attributes);
                    else if (col_name == "log_attributes")
                    {
                        Map log_attributes;
                        log_attributes.reserve(log_record.attributes_size());
                        for (const auto & attr : log_record.attributes())
                            log_attributes.push_back(Tuple{attr.key(), anyValueToString(attr.value())});
                        columns[i]->insert(std::move(log_attributes));
                    }
                    else
                        columns[i]->insertDefault();
                }
            }
        }
    }

    ingestBlock(target_header.cloneWithColumns(std::move(columns)), storage_id, context);
}

void ingestMetrics(
    const opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest & request,
    const MetricsTargetStreams & target_streams,
    const Session & session)
{
    auto context = session.makeQueryContext();
    CurrentThread::QueryScope query_scope{context};

    struct Target
    {
        StoragePtr storage;
        Block header;
        MutableColumns columns;
    };

    auto init_target = [&context](std::optional<StorageID> id) -> std::optional<Target> {
        if (!id.has_value())
            return std::nullopt;

        auto target_storage = DatabaseCatalog::instance().getTable(*id, context);
        auto target_metadata = target_storage->getInMemoryMetadataPtr();
        auto header = target_metadata->getSampleBlock();
        auto columns = header.cloneEmptyColumns();

        return Target{.storage = std::move(target_storage), .header = std::move(header), .columns = std::move(columns)};
    };

    std::optional<Target> target_gauge = init_target(target_streams.gauge);
    std::optional<Target> target_sum = init_target(target_streams.sum);
    std::optional<Target> target_histogram = init_target(target_streams.histogram);
    std::optional<Target> target_exponential_histogram = init_target(target_streams.exponential_histogram);
    std::optional<Target> target_summary = init_target(target_streams.summary);

    for (const auto & resource_metrics : request.resource_metrics())
    {
        std::string service_name;
        Map resource_attributes;
        resource_attributes.reserve(resource_metrics.resource().attributes_size());
        for (const auto & res_attr : resource_metrics.resource().attributes())
        {
            auto value = anyValueToString(res_attr.value());
            resource_attributes.push_back(Tuple{res_attr.key(), value});
            if (res_attr.key() == "service.name")
                service_name = std::move(value);
        }

        for (const auto & scope_metrics : resource_metrics.scope_metrics())
        {
            Map scope_attributes;
            scope_attributes.reserve(scope_metrics.scope().attributes_size());
            for (const auto & res_attr : scope_metrics.scope().attributes())
            {
                auto value = anyValueToString(res_attr.value());
                scope_attributes.push_back(Tuple{res_attr.key(), value});
            }

            for (const auto & metric : scope_metrics.metrics())
            {
                Map metric_metadata;
                metric_metadata.reserve(metric.metadata_size());
                for (const auto & metadata : metric.metadata())
                {
                    auto value = anyValueToString(metadata.value());
                    metric_metadata.push_back(Tuple{metadata.key(), value});
                }

                auto write_data_points =
                    [&service_name, &resource_metrics, &resource_attributes, &scope_metrics, &scope_attributes, &metric, &metric_metadata](
                        Target & target, const auto & metric_data) {
                        constexpr bool is_gauge
                            = std::is_same_v<std::remove_cvref_t<decltype(metric_data)>, opentelemetry::proto::metrics::v1::Gauge>;
                        constexpr bool is_sum
                            = std::is_same_v<std::remove_cvref_t<decltype(metric_data)>, opentelemetry::proto::metrics::v1::Sum>;
                        constexpr bool is_histogram
                            = std::is_same_v<std::remove_cvref_t<decltype(metric_data)>, opentelemetry::proto::metrics::v1::Histogram>;
                        constexpr bool is_exponential_histogram = std::
                            is_same_v<std::remove_cvref_t<decltype(metric_data)>, opentelemetry::proto::metrics::v1::ExponentialHistogram>;
                        constexpr bool is_summary
                            = std::is_same_v<std::remove_cvref_t<decltype(metric_data)>, opentelemetry::proto::metrics::v1::Summary>;

                        for (const auto & data_point : metric_data.data_points())
                        {
                            for (size_t i = 0; i < target.header.columns(); ++i)
                            {
                                const auto & col_name = target.header.getByPosition(i).name;
                                if (col_name == "resource_attributes")
                                    target.columns[i]->insert(resource_attributes);
                                else if (col_name == "resource_schema_url")
                                    target.columns[i]->insert(resource_metrics.schema_url());
                                else if (col_name == "scope_name")
                                    target.columns[i]->insert(scope_metrics.scope().name());
                                else if (col_name == "scope_version")
                                    target.columns[i]->insert(scope_metrics.scope().version());
                                else if (col_name == "scope_attributes")
                                    target.columns[i]->insert(scope_attributes);
                                else if (col_name == "scope_dropped_attr_count")
                                    target.columns[i]->insert(scope_metrics.scope().dropped_attributes_count());
                                else if (col_name == "scope_schema_url")
                                    target.columns[i]->insert(scope_metrics.schema_url());
                                else if (col_name == "service_name")
                                    target.columns[i]->insert(service_name);
                                else if (col_name == "metric_name")
                                    target.columns[i]->insert(metric.name());
                                else if (col_name == "metric_description")
                                    target.columns[i]->insert(metric.description());
                                else if (col_name == "metric_unit")
                                    target.columns[i]->insert(metric.unit());
                                else if (col_name == "attributes")
                                    target.columns[i]->insert(metric_metadata);
                                else if (col_name == "start_time_unix")
                                    target.columns[i]->insert(Decimal64(data_point.start_time_unix_nano()));
                                else if (col_name == "time_unix")
                                    target.columns[i]->insert(Decimal64(data_point.time_unix_nano()));
                                else if (col_name == "value")
                                {
                                    if constexpr (is_gauge || is_sum)
                                        target.columns[i]->insert(toDouble(data_point));
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "count")
                                {
                                    if constexpr (is_histogram || is_exponential_histogram || is_summary)
                                        target.columns[i]->insert(data_point.count());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "sum")
                                {
                                    if constexpr (is_histogram || is_exponential_histogram || is_summary)
                                        target.columns[i]->insert(data_point.sum());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "scale")
                                {
                                    if constexpr (is_exponential_histogram)
                                        target.columns[i]->insert(data_point.scale());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "zero_count")
                                {
                                    if constexpr (is_exponential_histogram)
                                        target.columns[i]->insert(data_point.zero_count());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "bucket_counts")
                                {
                                    if constexpr (is_histogram)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.bucket_counts_size());
                                        for (const auto & bc : data_point.bucket_counts())
                                            arr.push_back(bc);
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "explicit_bounds")
                                {
                                    if constexpr (is_histogram)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.explicit_bounds_size());
                                        for (const auto & eb : data_point.explicit_bounds())
                                            arr.push_back(eb);
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "positive_offset")
                                {
                                    if constexpr (is_exponential_histogram)
                                        target.columns[i]->insert(data_point.positive().offset());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "positive_bucket_counts")
                                {
                                    if constexpr (is_exponential_histogram)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.positive().bucket_counts_size());
                                        for (const auto & bc : data_point.positive().bucket_counts())
                                            arr.push_back(bc);
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "negative_offset")
                                {
                                    if constexpr (is_exponential_histogram)
                                        target.columns[i]->insert(data_point.negative().offset());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "negative_bucket_counts")
                                {
                                    if constexpr (is_exponential_histogram)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.negative().bucket_counts_size());
                                        for (const auto & bc : data_point.negative().bucket_counts())
                                            arr.push_back(bc);
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "value_at_quantiles.quantile")
                                {
                                    if constexpr (is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.quantile_values_size());
                                        for (const auto & value_at_quantile : data_point.quantile_values())
                                            arr.push_back(value_at_quantile.quantile());
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "value_at_quantiles.value")
                                {
                                    if constexpr (is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.quantile_values_size());
                                        for (const auto & value_at_quantile : data_point.quantile_values())
                                            arr.push_back(value_at_quantile.value());
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "exemplars.filtered_attributes")
                                {
                                    if constexpr (!is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.exemplars_size());
                                        for (const auto & ex : data_point.exemplars())
                                        {
                                            Map attrs;
                                            attrs.reserve(ex.filtered_attributes_size());
                                            for (const auto & attr : ex.filtered_attributes())
                                                attrs.push_back(Tuple{attr.key(), anyValueToString(attr.value())});
                                            arr.push_back(std::move(attrs));
                                        }
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "exemplars.time_unix")
                                {
                                    if constexpr (!is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.exemplars_size());
                                        for (const auto & ex : data_point.exemplars())
                                            arr.push_back(Decimal64(ex.time_unix_nano()));
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "exemplars.value")
                                {
                                    if constexpr (!is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.exemplars_size());
                                        for (const auto & ex : data_point.exemplars())
                                            arr.push_back(toDouble(ex));
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "exemplars.span_id")
                                {
                                    if constexpr (!is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.exemplars_size());
                                        for (const auto & ex : data_point.exemplars())
                                            arr.push_back(toHexID(ex.span_id()));
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "exemplars.trace_id")
                                {
                                    if constexpr (!is_summary)
                                    {
                                        Array arr;
                                        arr.reserve(data_point.exemplars_size());
                                        for (const auto & ex : data_point.exemplars())
                                            arr.push_back(toHexID(ex.trace_id()));
                                        target.columns[i]->insert(std::move(arr));
                                    }
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "flags")
                                    target.columns[i]->insert(data_point.flags());
                                else if (col_name == "min")
                                {
                                    if constexpr (is_histogram || is_exponential_histogram)
                                        target.columns[i]->insert(data_point.min());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "max")
                                {
                                    if constexpr (is_histogram || is_exponential_histogram)
                                        target.columns[i]->insert(data_point.max());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "aggregation_temporality")
                                {
                                    if constexpr (is_sum || is_histogram || is_exponential_histogram)
                                        target.columns[i]->insert(static_cast<Int32>(metric_data.aggregation_temporality()));
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "is_monotonic")
                                {
                                    if constexpr (is_sum)
                                        target.columns[i]->insert(metric_data.is_monotonic());
                                    else
                                        target.columns[i]->insertDefault();
                                }
                                else if (col_name == "_tp_time")
                                    target.columns[i]->insert(Decimal64(data_point.time_unix_nano() / 1'000'000));
                                else
                                    target.columns[i]->insertDefault();
                            }
                        }
                    };

                switch (metric.data_case())
                {
                    case opentelemetry::proto::metrics::v1::Metric::kGauge:
                        if (target_gauge)
                            write_data_points(*target_gauge, metric.gauge());
                        break;
                    case opentelemetry::proto::metrics::v1::Metric::kSum:
                        if (target_sum)
                            write_data_points(*target_sum, metric.sum());
                        break;
                    case opentelemetry::proto::metrics::v1::Metric::kHistogram:
                        if (target_histogram)
                            write_data_points(*target_histogram, metric.histogram());
                        break;
                    case opentelemetry::proto::metrics::v1::Metric::kExponentialHistogram:
                        if (target_exponential_histogram)
                            write_data_points(*target_exponential_histogram, metric.exponential_histogram());
                        break;
                    case opentelemetry::proto::metrics::v1::Metric::kSummary:
                        if (target_summary)
                            write_data_points(*target_summary, metric.summary());
                        break;
                    default:
                }
            }
        }
    }

    auto write_target = [&context](std::optional<Target> & target) {
        if (!target.has_value())
            return;
        ingestBlock(target->header.cloneWithColumns(std::move(target->columns)), target->storage->getStorageID(), context);
    };

    write_target(target_gauge);
    write_target(target_sum);
    write_target(target_histogram);
    write_target(target_exponential_histogram);
    write_target(target_summary);
}

void ingestTrace(
    const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest & request,
    const StorageID & storage_id,
    const Session & session)
{
    auto context = session.makeQueryContext();
    CurrentThread::QueryScope query_scope{context};

    auto target_storage = DatabaseCatalog::instance().getTable(storage_id, context);
    auto target_metadata = target_storage->getInMemoryMetadataPtr();
    auto target_header = target_metadata->getSampleBlock();

    auto columns = target_header.cloneEmptyColumns();
    for (const auto & resource_spans : request.resource_spans())
    {
        std::string service_name;
        Map resource_attributes;
        resource_attributes.reserve(resource_spans.resource().attributes_size());
        for (const auto & res_attr : resource_spans.resource().attributes())
        {
            auto value = anyValueToString(res_attr.value());
            resource_attributes.push_back(Tuple{res_attr.key(), value});
            if (res_attr.key() == "service.name")
                service_name = std::move(value);
        }

        for (const auto & scope_spans : resource_spans.scope_spans())
        {
            for (const auto & span : scope_spans.spans())
            {
                for (size_t i = 0; i < target_header.columns(); ++i)
                {
                    const auto & col_name = target_header.getByPosition(i).name;
                    if (col_name == "_tp_time")
                        columns[i]->insert(Decimal64(span.end_time_unix_nano() / 1'000'000));
                    else if (col_name == "trace_id")
                        columns[i]->insert(toHexID(span.trace_id()));
                    else if (col_name == "span_id")
                        columns[i]->insert(toHexID(span.span_id()));
                    else if (col_name == "parent_span_id")
                        columns[i]->insert(toHexID(span.parent_span_id()));
                    else if (col_name == "trace_state")
                        columns[i]->insert(span.trace_state());
                    else if (col_name == "span_name")
                        columns[i]->insert(span.name());
                    else if (col_name == "span_kind")
                        columns[i]->insert(span.SpanKind_Name(span.kind()));
                    else if (col_name == "service_name")
                        columns[i]->insert(service_name);
                    else if (col_name == "resource_attributes")
                        columns[i]->insert(resource_attributes);
                    else if (col_name == "scope_name")
                        columns[i]->insert(scope_spans.scope().name());
                    else if (col_name == "scope_version")
                        columns[i]->insert(scope_spans.scope().version());
                    else if (col_name == "span_attributes")
                    {
                        Map span_attributes;
                        span_attributes.reserve(span.attributes_size());
                        for (const auto & attr : span.attributes())
                            span_attributes.push_back(Tuple{attr.key(), anyValueToString(attr.value())});
                        columns[i]->insert(std::move(span_attributes));
                    }
                    else if (col_name == "start_time_ns")
                        columns[i]->insert(span.start_time_unix_nano());
                    else if (col_name == "end_time_ns")
                        columns[i]->insert(span.end_time_unix_nano());
                    else if (col_name == "duration")
                        columns[i]->insert(span.end_time_unix_nano() - span.start_time_unix_nano());
                    else if (col_name == "status_code")
                        columns[i]->insert(Status_StatusCode_Name(span.status().code()));
                    else if (col_name == "status_message")
                        columns[i]->insert(span.status().message());
                    else if (col_name == "events.timestamp")
                    {
                        Array arr;
                        arr.reserve(span.events_size());
                        for (const auto & evt : span.events())
                            arr.push_back(Decimal64(evt.time_unix_nano()));
                        columns[i]->insert(std::move(arr));
                    }
                    else if (col_name == "events.name")
                    {
                        Array arr;
                        arr.reserve(span.events_size());
                        for (const auto & evt : span.events())
                            arr.push_back(evt.name());
                        columns[i]->insert(std::move(arr));
                    }
                    else if (col_name == "events.attributes")
                    {
                        Array arr;
                        arr.reserve(span.events_size());
                        for (const auto & evt : span.events())
                        {
                            Map attrs;
                            attrs.reserve(evt.attributes_size());
                            for (const auto & attr : evt.attributes())
                                attrs.push_back(Tuple{attr.key(), anyValueToString(attr.value())});
                            arr.push_back(std::move(attrs));
                        }
                        columns[i]->insert(std::move(arr));
                    }
                    else if (col_name == "links.trace_id")
                    {
                        Array arr;
                        arr.reserve(span.links_size());
                        for (const auto & link : span.links())
                            arr.push_back(toHexID(link.trace_id()));
                        columns[i]->insert(std::move(arr));
                    }
                    else if (col_name == "links.span_id")
                    {
                        Array arr;
                        arr.reserve(span.links_size());
                        for (const auto & link : span.links())
                            arr.push_back(toHexID(link.span_id()));
                        columns[i]->insert(std::move(arr));
                    }
                    else if (col_name == "links.trace_state")
                    {
                        Array arr;
                        arr.reserve(span.links_size());
                        for (const auto & link : span.links())
                            arr.push_back(link.trace_state());
                        columns[i]->insert(std::move(arr));
                    }
                    else if (col_name == "links.attributes")
                    {
                        Array arr;
                        arr.reserve(span.links_size());
                        for (const auto & link : span.links())
                        {
                            Map attrs;
                            attrs.reserve(link.attributes_size());
                            for (const auto & attr : link.attributes())
                                attrs.push_back(Tuple{attr.key(), anyValueToString(attr.value())});
                            arr.push_back(std::move(attrs));
                        }
                        columns[i]->insert(std::move(arr));
                    }
                    else
                        columns[i]->insertDefault();
                }
            }
        }
    }

    ingestBlock(target_header.cloneWithColumns(std::move(columns)), storage_id, context);
}

}
