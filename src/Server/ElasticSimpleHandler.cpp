#include <Server/ElasticSimpleHandler.h>

#include <IO/HTTPCommon.h>
#include <IO/WriteHelpers.h>
#include <Server/HTTP/WriteBufferFromHTTPServerResponse.h>
#include <Server/IServer.h>
#include <Common/logger_useful.h>

#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>

namespace DB
{

ElasticSimpleHandler::ElasticSimpleHandler(IServer & server_, std::string body_, std::string content_type_)
    : server(server_), body(std::move(body_)), content_type(content_type_)
{
}

void ElasticSimpleHandler::handleRequest(
    HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & /*write_event*/)
{
    if (request.getVersion() == HTTPServerRequest::HTTP_1_1)
        response.setChunkedTransferEncoding(true);

    LOG_INFO(getLogger("ElasticSimpleHandler"), "{} {}", request.getMethod(), request.getURI());

    setResponseDefaultHeaders(response);
    response.set("X-Elastic-Product", "Elasticsearch");
    response.setContentType(content_type);
    response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_OK);

    WriteBufferFromHTTPServerResponse out(response, request.getMethod() == HTTPRequest::HTTP_HEAD);
    writeString(body, out);
    out.finalize();
}

}
