#pragma once

#include <Server/HTTP/HTTPRequestHandler.h>

namespace DB
{

class IServer;

/// Simple handler that returns a fixed JSON body with the Elastic product header.
class ElasticSimpleHandler final : public HTTPRequestHandler
{
public:
    ElasticSimpleHandler(IServer & server_, std::string body_, std::string content_type_);

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

private:
    [[maybe_unused]] IServer & server;
    std::string body;
    std::string content_type;
};

}
