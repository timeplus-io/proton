#pragma once

#include <Core/Block.h>
#include <IO/ReadBuffer.h>
#include <Parsers/IAST_fwd.h>
#include <Server/HTTP/HTTPRequestHandler.h>
#include "Storages/IStorage_fwd.h"

#include <Poco/Exception.h>


namespace DB
{
namespace ExternalStream
{
class DatadogAgent;
}

namespace DDA
{
struct MessageHeader;
using MessageHeaderPtr = std::shared_ptr<MessageHeader>;
}

class IServer;
class Session;
class Block;

class DDAException final : public Poco::Exception
{
public:
    using HTTPStatus = HTTPResponse::HTTPStatus;

    DDAException(HTTPStatus http_status_, const std::string & msg, int code) : Exception(msg, code), http_status(http_status_) { }

    [[nodiscard]] HTTPStatus httpStatus() const { return http_status; }

private:
    HTTPStatus http_status;
};

class DatadogAgentHandler : public HTTPRequestHandler
{
public:
    using HTTPStatus = HTTPResponse::HTTPStatus;

    explicit DatadogAgentHandler(IServer & server_, LoggerPtr & logger_);
    ~DatadogAgentHandler() override;

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

protected:
    virtual Block parseToBlock(ReadBuffer & rb) = 0;
    virtual void sendResponse(HTTPServerResponse & response, HTTPStatus status);
    virtual void sendErrorResponse(HTTPServerResponse & response, const DDAException & ex);

    void prepareInsertQuery(const StoragePtr & storage, const std::vector<std::string> & columns);

    struct ResponseBody
    {
        std::string text;
        int code;
    };

    ExternalStream::DatadogAgent & server;
    std::unique_ptr<Session> session;

    Block header;
    std::vector<int> dda_column_positions;
    ASTPtr insert_query;
    ContextMutablePtr insert_context;

    LoggerPtr & logger;
};

}
