#pragma once

#include <Server/ElasticHTTPHandler.h>
#include <Server/HTTP/HTTPRequestHandlerFactory.h>

namespace DB
{

class ElasticHTTPRequestHandlerFactory : public HTTPRequestHandlerFactory
{
public:
    explicit ElasticHTTPRequestHandlerFactory(IServer & server_) : server(server_) { }

    std::unique_ptr<HTTPRequestHandler> createRequestHandler(const HTTPServerRequest & request) override;

private:
    IServer & server;
};

}
