#pragma once

#include <Server/Datadog/DatadogAgentHandler.h>

namespace DB
{

class DatadogAgentLogHandler final : public DatadogAgentHandler
{
public:
    explicit DatadogAgentLogHandler(IServer & server_, LoggerPtr & logger_);

protected:
    Block parseToBlock(ReadBuffer & rb) override;
};

}
