#pragma once

#include <IO/ReadBuffer.h>
#include <Interpreters/StorageID.h>
#include <Server/HTTP/HTTPRequestHandler.h>
#include <Server/OpenTelemetry/Common.h>
#include <Storages/IStorage_fwd.h>

#include <Poco/Exception.h>
#include <Poco/URI.h>


namespace DB
{

class IServer;

class OpenTelemetryLogsRequestHandler final : public HTTPRequestHandler
{
public:
    OpenTelemetryLogsRequestHandler(IServer & server_, StorageID target_stream_id_)
        : server(server_), target_stream_id(std::move(target_stream_id_))
    {
    }

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

private:
    void write(HTTPServerRequest & request);

    IServer & server;
    StorageID target_stream_id;
};

class OpenTelemetryMetricsRequestHandler final : public HTTPRequestHandler
{
public:
    OpenTelemetryMetricsRequestHandler(IServer & server_, OpenTelemetry::MetricsTargetStreams target_streams_)
        : server(server_), target_streams(std::move(target_streams_))
    {
    }

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

private:
    void write(HTTPServerRequest & request);

    IServer & server;
    OpenTelemetry::MetricsTargetStreams target_streams;
};

class OpenTelemetryTracesRequestHandler final : public HTTPRequestHandler
{
public:
    OpenTelemetryTracesRequestHandler(IServer & server_, StorageID target_stream_id_);

    void handleRequest(HTTPServerRequest & request, HTTPServerResponse & response, const ProfileEvents::Event & write_event) override;

private:
    void write(HTTPServerRequest & request);

    IServer & server;
    StorageID target_stream_id;
};

}
