#include <Server/OpenTelemetry/OpenTelemetryHandler.h>

#include <Columns/IColumn.h>
#include <Core/ServerSettings.h>
#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>
#include <Server/IServer.h>
#include <Server/OpenTelemetry/Common.h>
#include <Storages/IStorage.h>
#include <Common/Exception.h>
#include <Common/ThreadStatus.h>
#include <Common/setThreadName.h>

#include <Server/OpenTelemetry/opentelemetry/proto/collector/logs/v1/logs_service.pb.h>
#include <Server/OpenTelemetry/opentelemetry/proto/collector/metrics/v1/metrics_service.pb.h>
#include <Server/OpenTelemetry/opentelemetry/proto/collector/trace/v1/trace_service.pb.h>

#include <limits>

namespace DB
{

namespace ErrorCodes
{
extern const int SERIALIZATION_ERROR;
extern const int LIMIT_EXCEEDED;
}

namespace
{

/// Reads the (possibly compressed) request body.
/// The decompressed size is bounded by `max_body_size` to protect against compression bombs.
String readRequestBody(HTTPServerRequest & request, size_t max_body_size)
{
    /// Reject oversized bodies early when the client declares their size.
    if (max_body_size != 0 && request.hasContentLength() && static_cast<UInt64>(request.getContentLength()) > max_body_size)
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "OpenTelemetry request body is too large: {} bytes, the limit is {} bytes",
            request.getContentLength(),
            max_body_size);

    /// Handle content compression
    auto content_encoding = request.get("Content-Encoding", "");
    auto wrapped_buffer = wrapReadBufferWithCompressionMethod(
        wrapReadBufferReference(request.getStream()), chooseCompressionMethod({}, content_encoding));

    String body;
    if (max_body_size == 0)
    {
        readStringUntilEOF(body, *wrapped_buffer);
        return body;
    }

    /// Bound the decompressed size, this is what actually stops a compression bomb.
    /// Read one extra byte so that a body of exactly `max_body_size` is not rejected.
    const size_t read_limit = max_body_size == std::numeric_limits<size_t>::max() ? max_body_size : max_body_size + 1;
    LimitReadBuffer limited(*wrapped_buffer, {.read_no_more = read_limit, .excetion_hint = "the decompressed OpenTelemetry request body"});
    readStringUntilEOF(body, limited);

    if (body.size() > max_body_size)
        throw Exception(ErrorCodes::LIMIT_EXCEEDED, "Decompressed OpenTelemetry request body exceeds the limit of {} bytes", max_body_size);

    return body;
}

}

void OpenTelemetryLogsRequestHandler::handleRequest(
    HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    setThreadName("OtelLogs");
    ThreadStatus thread_status;

    response.setContentType("application/x-protobuf");

    try
    {
        write(request);

        std::string out;
        opentelemetry::proto::collector::logs::v1::ExportLogsServiceResponse otlp_resp;
        if (!otlp_resp.SerializeToString(&out))
            throw Exception(ErrorCodes::SERIALIZATION_ERROR, "Failed in serializing response message");

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_OK);
        response.setContentLength(out.size());
        response.send()->write(out);
    }
    catch (const Exception & ex)
    {
        if (ex.code() == ErrorCodes::BAD_ARGUMENTS || ex.code() == ErrorCodes::LIMIT_EXCEEDED)
        {
            const bool too_large = ex.code() == ErrorCodes::LIMIT_EXCEEDED;
            /// The request body may not have been fully consumed, so the connection cannot be reused.
            if (too_large)
                response.setKeepAlive(false);

            response.setStatusAndReason(
                too_large ? HTTPResponse::HTTPStatus::HTTP_REQUESTENTITYTOOLARGE : HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
            response.setContentLength(0);
            response.send();
            return;
        }

        LOG_ERROR(getLogger("OpenTelemetryLogsRequestHandler"), "Failed to sink logs: {}", ex.displayText());

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_INTERNAL_SERVER_ERROR);
        response.setContentLength(0);
        response.send();
        return;
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("OpenTelemetryLogsRequestHandler"));

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_INTERNAL_SERVER_ERROR);
        response.setContentLength(0);
        response.send();
        return;
    }
}

void OpenTelemetryLogsRequestHandler::write(HTTPServerRequest & request)
{
    Session session{server.context(), ClientInfo::Interface::HTTP};

    const size_t max_body_size = server.context()->getServerSettings().max_http_request_body_size;
    String event_raw = readRequestBody(request, max_body_size);

    opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest otlp_req;
    if (!otlp_req.ParseFromString(event_raw))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not parse logs service request");

    OpenTelemetry::ingestLogs(otlp_req, target_stream_id, session);
}

void OpenTelemetryMetricsRequestHandler::handleRequest(
    HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    setThreadName("OtelLogs");
    ThreadStatus thread_status;

    response.setContentType("application/x-protobuf");

    try
    {
        write(request);

        std::string out;
        opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceResponse otlp_resp;
        if (!otlp_resp.SerializeToString(&out))
            throw Exception(ErrorCodes::SERIALIZATION_ERROR, "Failed in serializing response message");

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_OK);
        response.setContentLength(out.size());
        response.send()->write(out);
    }
    catch (const Exception & ex)
    {
        if (ex.code() == ErrorCodes::BAD_ARGUMENTS || ex.code() == ErrorCodes::LIMIT_EXCEEDED)
        {
            const bool too_large = ex.code() == ErrorCodes::LIMIT_EXCEEDED;
            /// The request body may not have been fully consumed, so the connection cannot be reused.
            if (too_large)
                response.setKeepAlive(false);

            response.setStatusAndReason(
                too_large ? HTTPResponse::HTTPStatus::HTTP_REQUESTENTITYTOOLARGE : HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
            response.setContentLength(0);
            response.send();
            return;
        }

        LOG_ERROR(getLogger("OpenTelemetryLogsRequestHandler"), "Failed to sink logs: {}", ex.displayText());

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_INTERNAL_SERVER_ERROR);
        response.setContentLength(0);
        response.send();
        return;
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("OpenTelemetryLogsRequestHandler"));

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_INTERNAL_SERVER_ERROR);
        response.setContentLength(0);
        response.send();
        return;
    }
}

void OpenTelemetryMetricsRequestHandler::write(HTTPServerRequest & request)
{
    Session session{server.context(), ClientInfo::Interface::HTTP};

    const size_t max_body_size = server.context()->getServerSettings().max_http_request_body_size;
    String event_raw = readRequestBody(request, max_body_size);

    opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest otlp_req;
    if (!otlp_req.ParseFromString(event_raw))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not parse logs service request");

    OpenTelemetry::ingestMetrics(otlp_req, target_streams, session);
}

OpenTelemetryTracesRequestHandler::OpenTelemetryTracesRequestHandler(IServer & server_, StorageID target_stream_id_)
    : server(server_), target_stream_id(std::move(target_stream_id_))
{
}

void OpenTelemetryTracesRequestHandler::handleRequest(
    HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event &)
{
    setThreadName("OtelTraces");
    ThreadStatus thread_status;

    response.setContentType("application/x-protobuf");

    try
    {
        write(request);

        std::string out;
        opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse otlp_resp;
        if (!otlp_resp.SerializeToString(&out))
            throw Exception(ErrorCodes::SERIALIZATION_ERROR, "Failed in serializing response message");

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_OK);
        response.setContentLength(out.size());
        response.send()->write(out);
    }
    catch (const Exception & ex)
    {
        if (ex.code() == ErrorCodes::BAD_ARGUMENTS || ex.code() == ErrorCodes::LIMIT_EXCEEDED)
        {
            const bool too_large = ex.code() == ErrorCodes::LIMIT_EXCEEDED;
            /// The request body may not have been fully consumed, so the connection cannot be reused.
            if (too_large)
                response.setKeepAlive(false);

            response.setStatusAndReason(
                too_large ? HTTPResponse::HTTPStatus::HTTP_REQUESTENTITYTOOLARGE : HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
            response.setContentLength(0);
            response.send();
            return;
        }

        LOG_ERROR(getLogger("OpenTelemetryTracesRequestHandler"), "Failed to sink traces: {}", ex.displayText());

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_INTERNAL_SERVER_ERROR);
        response.setContentLength(0);
        response.send();
        return;
    }
    catch (...)
    {
        tryLogCurrentException(getLogger("OpenTelemetryTracesRequestHandler"));

        response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_INTERNAL_SERVER_ERROR);
        response.setContentLength(0);
        response.send();
        return;
    }
}

void OpenTelemetryTracesRequestHandler::write(HTTPServerRequest & request)
{
    Session session{server.context(), ClientInfo::Interface::HTTP};

    const size_t max_body_size = server.context()->getServerSettings().max_http_request_body_size;
    String event_raw = readRequestBody(request, max_body_size);

    opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest otlp_req;
    if (!otlp_req.ParseFromString(event_raw))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not parse trace service request");

    OpenTelemetry::ingestTrace(otlp_req, target_stream_id, session);
}

}
