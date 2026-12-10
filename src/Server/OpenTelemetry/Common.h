#pragma once

#include <Interpreters/StorageID.h>


namespace opentelemetry::proto::collector
{
namespace logs::v1
{
class ExportLogsServiceRequest;
}

namespace metrics::v1
{
class ExportMetricsServiceRequest;
}

namespace trace::v1
{
class ExportTraceServiceRequest;
}
}

namespace DB
{

class Session;

namespace OpenTelemetry
{

struct MetricsTargetStreams
{
    std::optional<StorageID> gauge;
    std::optional<StorageID> sum;
    std::optional<StorageID> histogram;
    std::optional<StorageID> exponential_histogram;
    std::optional<StorageID> summary;
};

void ingestLogs(
    const opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest & request, const StorageID & storage_id, const Session & session);

void ingestMetrics(
    const opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest & request,
    const MetricsTargetStreams & target_streams,
    const Session & session);

void ingestTrace(
    const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest & request, const StorageID & storage_id, const Session & session);
}

}
