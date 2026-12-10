#include <Server/Datadog/DatadogAgentLogHandler.h>

#include "config.h"

#if USE_GRPC

#include <ExternalProtocols/Datadog/DDAModel.h>
#include <Storages/ExternalStream/Datadog/DatadogAgent.h>

#include <Common/logger_useful.h>


namespace DB
{

DatadogAgentLogHandler::DatadogAgentLogHandler(IServer & server_, LoggerPtr & logger_) : DatadogAgentHandler(server_, logger_)
{
    /// field naming convention: : 1. lower_case and name is the field name in protobuf definition; 2. '.' as separator for different level
    /// for example, resources_type, means, 'type' property of 'resoureces' field in protobuf definition of 'MetricSerices' record.
    ///
    /// field index:
    /// message: 0, string,
    /// status: 1, low_cardinality(string),
    /// timestamp 2, int64,
    /// hostname: 3, string,
    /// service: 4, string,
    /// ddsource: 5, low_cardinality(string),
    /// ddtags: 6, string
    std::vector<std::string> columns = {"message", "status", "timestamp", "hostname", "service", "ddsource", "ddtags"};
    const StoragePtr storage = server.getTargetStream(ExternalStream::DDADataType::Log);

    prepareInsertQuery(storage, columns);
}
Block DatadogAgentLogHandler::parseToBlock(ReadBuffer & rb)
{
    LOG_DEBUG(logger, "Process 'log' data from datadog");
    return DDA::decodeLog(rb, header, dda_column_positions);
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

DatadogAgentLogHandler::DatadogAgentLogHandler(IServer & server_, LoggerPtr & logger_) : DatadogAgentHandler(server_, logger_) { }

Block DatadogAgentLogHandler::parseToBlock(ReadBuffer &)
{
    throw DDAException{
        HTTPStatus::HTTP_NOT_IMPLEMENTED,
        "Datadog Agent external stream requires gRPC support, but GRPC is disabled in this build.",
        ErrorCodes::SUPPORT_IS_DISABLED};
}

}

#endif
