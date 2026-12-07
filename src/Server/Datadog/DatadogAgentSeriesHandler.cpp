#include <Server/Datadog/DatadogAgentSeriesHandler.h>

#include "config.h"

#if USE_GRPC

#include <ExternalProtocols/Datadog/DDAModel.h>
#include <Storages/ExternalStream/Datadog/DatadogAgent.h>

#include <Common/logger_useful.h>


namespace DB
{
DatadogAgentSeriesHandler::DatadogAgentSeriesHandler(IServer & server_, LoggerPtr & logger_) : DatadogAgentHandler(server_, logger_)
{
    /// field naming convention: : 1. lower_case and name is the field name in protobuf definition; 2. '.' as separator for different level
    /// for example, resources_type, means, 'type' property of 'resoureces' field in protobuf definition of 'MetricSerices' record.
    ///
    /// field index:
    /// resources.type: 0, array(low_cardinality(string)),
    /// resources.name: 1, array(string),
    /// metric: 2, low_cardinality(string),
    /// tags: 3, array(string)
    /// points.value: 4, float64,
    /// points.timestamp: 5, int64
    /// type: 6, enum()
    /// unit: 7, low_cardinality(string)
    /// source_type_name: 8, low_cardinality(string)
    /// interval: 9, int64
    /// metadata.origin.origin_product: 10, uint32
    /// metadata.origin.origin_category: 11, uint32
    /// metadata.origin.origin_service: 12, uint32
    const std::vector<std::string> columns
        = {"resources.type",
           "resources.name",
           "metric",
           "tags",
           "points.value",
           "points.timestamp",
           "type",
           "unit",
           "source_type_name",
           "interval",
           "metadata.origin.origin_product",
           "metadata.origin.origin_category",
           "metadata.origin.origin_category"};
    const StoragePtr storage = server.getTargetStream(ExternalStream::DDADataType::Metric);

    prepareInsertQuery(storage, columns);
}
Block DatadogAgentSeriesHandler::parseToBlock(ReadBuffer & rb)
{
    LOG_DEBUG(logger, "Process 'metric' data from datadog");
    return DDA::decodeMetric(rb, header, dda_column_positions);
}

}

#else

#include <Common/ErrorCodes.h>

namespace DB
{
namespace ErrorCodes
{
extern const int SUPPORT_IS_DISABLED;
}

DatadogAgentSeriesHandler::DatadogAgentSeriesHandler(IServer & server_, LoggerPtr & logger_) : DatadogAgentHandler(server_, logger_) { }

Block DatadogAgentSeriesHandler::parseToBlock(ReadBuffer &)
{
    throw DDAException{
        HTTPStatus::HTTP_NOT_IMPLEMENTED,
        "Datadog Agent external stream requires gRPC support, but GRPC is disabled in this build.",
        ErrorCodes::SUPPORT_IS_DISABLED};
}

}

#endif
