#pragma once

#include <Server/HTTP/HTTPRequestHandlerFactory.h>
#include <Server/HTTPHandlerRequestFilter.h>
#include <Server/SplunkHECHandler.h>


namespace DB
{

class SplunkHECRequestHandlerFactory : public HTTPRequestHandlerFactory
{
public:
    explicit SplunkHECRequestHandlerFactory(IServer & server_) : server(server_) { }

    std::unique_ptr<HTTPRequestHandler> createRequestHandler(const HTTPServerRequest & request) override
    {
        const auto & uri = request.getURI();
        const auto & end = find_first_symbols<'?'>(uri.data(), uri.data() + uri.size());
        std::string_view endpoint(uri.data(), end - uri.data());

        if (checkExpression(endpoint, {"/services/collector", nullptr}))
            return std::make_unique<SplunkHECHandler>(server, false);

        if (checkExpression(endpoint, {"/services/collector/event", nullptr}))
            return std::make_unique<SplunkHECHandler>(server, false);

        if (checkExpression(endpoint, {"/services/collector/raw", nullptr}))
            return std::make_unique<SplunkHECHandler>(server, true);

        return nullptr;
    }

private:
    IServer & server;
};

}
