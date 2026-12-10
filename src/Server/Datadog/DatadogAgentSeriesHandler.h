#pragma once

#include <Server/Datadog/DatadogAgentHandler.h>

namespace DB
{

class DatadogAgentSeriesHandler final : public DatadogAgentHandler
{
public:
    explicit DatadogAgentSeriesHandler(IServer & server_, LoggerPtr & logger_);

protected:
    Block parseToBlock(ReadBuffer & rb) override;
};

}
