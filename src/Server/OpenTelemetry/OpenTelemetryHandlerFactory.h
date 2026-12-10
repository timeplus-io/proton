#pragma once

#include <Interpreters/StorageID.h>
#include <Server/HTTP/HTTPRequestHandlerFactory.h>
#include <Server/HTTPHandlerRequestFilter.h>
#include <Server/OpenTelemetry/Common.h>
#include <Server/OpenTelemetry/OpenTelemetryHandler.h>


namespace DB
{

class IServer;

class OpenTelemetryHandlerFactory : public HTTPRequestHandlerFactory
{
public:
    explicit OpenTelemetryHandlerFactory(
        IServer & server_,
        std::optional<StorageID> logs_target_stream_,
        OpenTelemetry::MetricsTargetStreams metrics_target_streams_,
        std::optional<StorageID> traces_target_stream_)
        : server(server_)
        , logs_target_stream(std::move(logs_target_stream_))
        , metrics_target_streams(std::move(metrics_target_streams_))
        , traces_target_stream(std::move(traces_target_stream_))
    {
        has_metrics_target_stream = metrics_target_streams.gauge || metrics_target_streams.sum || metrics_target_streams.histogram
            || metrics_target_streams.exponential_histogram || metrics_target_streams.summary;
    }

    std::unique_ptr<HTTPRequestHandler> createRequestHandler(const HTTPServerRequest & request) override
    {
        const auto & uri = request.getURI();
        const auto & end = find_first_symbols<'?'>(uri.data(), uri.data() + uri.size());
        std::string_view endpoint(uri.data(), end - uri.data());

        if (checkExpression(endpoint, {"/v1/logs", nullptr}) && logs_target_stream.has_value())
            return std::make_unique<OpenTelemetryLogsRequestHandler>(server, *logs_target_stream);

        if (checkExpression(endpoint, {"/v1/metrics", nullptr}) && has_metrics_target_stream)
            return std::make_unique<OpenTelemetryMetricsRequestHandler>(server, metrics_target_streams);

        if (checkExpression(endpoint, {"/v1/traces", nullptr}) && traces_target_stream.has_value())
            return std::make_unique<OpenTelemetryTracesRequestHandler>(server, *traces_target_stream);

        return nullptr;
    }

private:
    IServer & server;
    std::optional<StorageID> logs_target_stream;
    OpenTelemetry::MetricsTargetStreams metrics_target_streams;
    std::optional<StorageID> traces_target_stream;

    bool has_metrics_target_stream;
};

}
