#include <Server/OpenTelemetry/OpenTelemetryHandler.h>

#include <Columns/IColumn.h>
#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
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


namespace DB
{

namespace ErrorCodes
{
extern const int SERIALIZATION_ERROR;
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
        if (ex.code() == ErrorCodes::BAD_ARGUMENTS)
        {
            response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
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

    /// Handle content compression
    auto content_encoding = request.get("Content-Encoding", "");
    auto wrapped_buffer
        = wrapReadBufferWithCompressionMethod(wrapReadBufferReference(request.getStream()), chooseCompressionMethod({}, content_encoding));

    String event_raw;
    readStringUntilEOF(event_raw, *wrapped_buffer);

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
        if (ex.code() == ErrorCodes::BAD_ARGUMENTS)
        {
            response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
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

    /// Handle content compression
    auto content_encoding = request.get("Content-Encoding", "");
    auto wrapped_buffer
        = wrapReadBufferWithCompressionMethod(wrapReadBufferReference(request.getStream()), chooseCompressionMethod({}, content_encoding));

    String event_raw;
    readStringUntilEOF(event_raw, *wrapped_buffer);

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
        if (ex.code() == ErrorCodes::BAD_ARGUMENTS)
        {
            response.setStatusAndReason(HTTPResponse::HTTPStatus::HTTP_BAD_REQUEST);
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

    /// Handle content compression
    auto content_encoding = request.get("Content-Encoding", "");
    auto wrapped_buffer
        = wrapReadBufferWithCompressionMethod(wrapReadBufferReference(request.getStream()), chooseCompressionMethod({}, content_encoding));

    String event_raw;
    readStringUntilEOF(event_raw, *wrapped_buffer);

    opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest otlp_req;
    if (!otlp_req.ParseFromString(event_raw))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not parse trace service request");

    OpenTelemetry::ingestTrace(otlp_req, target_stream_id, session);
}

}
