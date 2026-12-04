#pragma once

#include <Server/HTTP/HTTPRequestHandler.h>

#include <IO/ReadBuffer.h>
#include <Storages/IStorage_fwd.h>
#include <Poco/Exception.h>
#include <Poco/URI.h>


namespace DB
{

namespace ExternalStream
{
class SplunkHEC;
}

class IServer;
class HTMLForm;
class Session;

struct Settings;

class SplunkException : public Poco::Exception
{
public:
    using HTTPStatus = HTTPResponse::HTTPStatus;

    SplunkException(HTTPStatus http_status_, const std::string & msg, int code) : Exception(msg, code), http_status(http_status_) { }

    [[nodiscard]] HTTPStatus httpStatus() const { return http_status; }

private:
    HTTPStatus http_status;
};

class SplunkHECHandler final : public HTTPRequestHandler
{
public:
    using HTTPStatus = HTTPResponse::HTTPStatus;

    SplunkHECHandler(IServer & server_, bool is_raw_);
    ~SplunkHECHandler() override;

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

private:
    StoragePtr getHECStream(const HTTPServerRequest & request, const HTMLForm & url_params);
    std::vector<std::pair<String, String>> getDefaultFieldValues(const HTMLForm & url_params);
    void ingestRawData(ReadBuffer & stream, const StoragePtr & storage, const HTMLForm & url_params);
    void ingestData(ReadBuffer & stream, const StoragePtr & storage, const HTMLForm & url_params);

    struct ResponseBody
    {
        std::string text;
        int code;
    };

    void sendResponse(HTTPServerResponse & response, HTTPStatus status, const ResponseBody & body);
    void sendErrorResponse(HTTPServerResponse & response, const SplunkException & ex);

    ExternalStream::SplunkHEC & server;
    bool is_raw;
    /// Reference to the immutable settings in the global context.
    /// Those settings are used only to extract a http request's parameters.
    /// See settings http_max_fields, http_max_field_name_size, http_max_field_value_size in HTMLForm.
    const Settings & default_settings;

    std::unique_ptr<Session> session;
};
}
