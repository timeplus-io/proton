#pragma once

#include <Server/Datadog/DatadogAgentHandler.h>

#include <Core/Block.h>


namespace DB
{

class DatadogAgentCollectorHandler final : public DatadogAgentHandler
{
public:
    explicit DatadogAgentCollectorHandler(IServer & server_, LoggerPtr & logger_);

protected:
    Block parseToBlock(ReadBuffer & rb) override;
    void sendResponse(HTTPServerResponse & response, HTTPStatus status) override;
};

}
