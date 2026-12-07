#pragma once

#include <Server/Datadog/DatadogAgentCollectorHandler.h>
#include <Server/Datadog/DatadogAgentHandler.h>
#include <Server/Datadog/DatadogAgentLogHandler.h>
#include <Server/Datadog/DatadogAgentSeriesHandler.h>
#include <Server/HTTP/HTTPRequestHandlerFactory.h>
#include <Server/HTTPHandlerRequestFilter.h>


namespace DB
{

class DatadogAgentHandlerFactory : public HTTPRequestHandlerFactory
{
public:
    explicit DatadogAgentHandlerFactory(IServer & server_) : server(server_) { }

    std::unique_ptr<HTTPRequestHandler> createRequestHandler(const HTTPServerRequest & request) override
    {
        const auto & uri = request.getURI();
        const auto & end = find_first_symbols<'?'>(uri.data(), uri.data() + uri.size());
        std::string_view endpoint(uri.data(), end - uri.data());

        if (checkExpression(endpoint, {"/api/v1/collector", nullptr}))
            return std::make_unique<DatadogAgentCollectorHandler>(server, logger);

        if (checkExpression(endpoint, {"/api/v2/series", nullptr}))
            return std::make_unique<DatadogAgentSeriesHandler>(server, logger);

        if (checkExpression(endpoint, {"/api/v2/logs", nullptr}))
            return std::make_unique<DatadogAgentLogHandler>(server, logger);

        return nullptr;
    }

private:
    IServer & server;

    LoggerPtr logger = getLogger("DDAHandler");
};

}
