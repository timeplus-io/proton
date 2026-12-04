#pragma once

#include <Server/HTTP/HTTPRequestHandler.h>

#include <IO/ReadBuffer.h>
#include <Parsers/IAST_fwd.h>
#include <Poco/Exception.h>

namespace DB
{

namespace ExternalStream
{
class ElasticHTTP;
}

class IServer;
class Session;

class ElasticHTTPHandler final : public HTTPRequestHandler
{
public:
    using HTTPStatus = HTTPResponse::HTTPStatus;

    ElasticHTTPHandler(IServer & server_, std::optional<std::string> default_index_from_path_);
    ~ElasticHTTPHandler() override;

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

private:
    std::pair<bool, std::string> processBulk(ReadBuffer & stream);

    void sendResponse(HTTPServerResponse & response, HTTPStatus status, const std::string & body);

    ExternalStream::ElasticHTTP & server;

    std::optional<std::string> default_index_from_path;

    ASTPtr insert_ast;
    ASTPtr insert_ast_without_id;

    std::unique_ptr<Session> session;

    LoggerPtr logger;
};

}
