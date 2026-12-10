#include <Server/OpenTelemetry/OpenTelemetryGRPCServer.h>

#if USE_GRPC

#include <Interpreters/Session.h>
#include <Interpreters/StorageID.h>
#include <Server/IServer.h>
#include <Server/OpenTelemetry/Common.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Server/OpenTelemetry/opentelemetry/proto/collector/logs/v1/logs_service.grpc.pb.h>
#include <Server/OpenTelemetry/opentelemetry/proto/collector/metrics/v1/metrics_service.grpc.pb.h>
#include <Server/OpenTelemetry/opentelemetry/proto/collector/trace/v1/trace_service.grpc.pb.h>

#include <Poco/FileStream.h>
#include <Poco/StreamCopier.h>

#include <grpc++/server_builder.h>
#include <grpc++/support/status.h>


namespace DB
{

namespace ErrorCodes
{
extern const int NETWORK_ERROR;
}

namespace
{

class LogsServiceImpl final : public opentelemetry::proto::collector::logs::v1::LogsService::CallbackService
{
public:
    LogsServiceImpl(IServer & server_, std::optional<StorageID> target_stream_id_)
        : server(server_), target_stream_id(std::move(target_stream_id_))
    {
    }

    grpc::ServerUnaryReactor * Export(
        grpc::CallbackServerContext * context,
        const opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest * request,
        opentelemetry::proto::collector::logs::v1::ExportLogsServiceResponse * /*response*/) override
    {
        auto * reactor = context->DefaultReactor();

        if (!target_stream_id.has_value())
        {
            reactor->Finish(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "Logs target stream is not set."));
            return reactor;
        }

        try
        {
            setThreadName("OtelLogs");

            ThreadStatus thread_status;
            Session session{server.context(), ClientInfo::Interface::GRPC};
            OpenTelemetry::ingestLogs(*request, *target_stream_id, session);

            reactor->Finish(grpc::Status::OK);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("OpenTelemetryGRPCServer"), __PRETTY_FUNCTION__);
            reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL, "Failed in ingest logs data."));
        }

        return reactor;
    }

private:
    IServer & server;
    std::optional<StorageID> target_stream_id;
};

class MetricsServiceImpl final : public opentelemetry::proto::collector::metrics::v1::MetricsService::CallbackService
{
public:
    MetricsServiceImpl(IServer & server_, OpenTelemetry::MetricsTargetStreams target_streams_)
        : server(server_), target_streams(std::move(target_streams_))
    {
        implemented = target_streams.gauge || target_streams.sum || target_streams.histogram || target_streams.exponential_histogram
            || target_streams.summary;
    }

    grpc::ServerUnaryReactor * Export(
        grpc::CallbackServerContext * context,
        const opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceRequest * request,
        opentelemetry::proto::collector::metrics::v1::ExportMetricsServiceResponse * /*response*/) override
    {
        auto * reactor = context->DefaultReactor();

        if (!implemented)
        {
            reactor->Finish(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "None of metrics target stream is set."));
            return reactor;
        }

        try
        {
            setThreadName("OtelMetrics");

            ThreadStatus thread_status;
            Session session{server.context(), ClientInfo::Interface::GRPC};
            OpenTelemetry::ingestMetrics(*request, target_streams, session);

            reactor->Finish(grpc::Status::OK);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("OpenTelemetryGRPCServer"), __PRETTY_FUNCTION__);
            reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL, "Failed in ingest metrics data."));
        }

        return reactor;
    }

private:
    IServer & server;
    OpenTelemetry::MetricsTargetStreams target_streams;
    bool implemented;
};

class TraceServiceImpl final : public opentelemetry::proto::collector::trace::v1::TraceService::CallbackService
{
public:
    TraceServiceImpl(IServer & server_, std::optional<StorageID> target_stream_id_)
        : server(server_), target_stream_id(std::move(target_stream_id_))
    {
    }

    grpc::ServerUnaryReactor * Export(
        grpc::CallbackServerContext * context,
        const opentelemetry::proto::collector::trace::v1::ExportTraceServiceRequest * request,
        opentelemetry::proto::collector::trace::v1::ExportTraceServiceResponse * /*response*/) override
    {
        auto * reactor = context->DefaultReactor();

        if (!target_stream_id.has_value())
        {
            reactor->Finish(grpc::Status(grpc::StatusCode::UNIMPLEMENTED, "Trace target stream is not set."));
            return reactor;
        }

        try
        {
            setThreadName("OtelTrace");

            ThreadStatus thread_status;
            Session session{server.context(), ClientInfo::Interface::GRPC};
            OpenTelemetry::ingestTrace(*request, *target_stream_id, session);

            reactor->Finish(grpc::Status::OK);
        }
        catch (...)
        {
            tryLogCurrentException(getLogger("OpenTelemetryGRPCServer"), __PRETTY_FUNCTION__);
            reactor->Finish(grpc::Status(grpc::StatusCode::INTERNAL, "Failed in ingest trace data."));
        }

        return reactor;
    }

private:
    IServer & server;
    std::optional<StorageID> target_stream_id;
};

} /// namespace

class OpenTelemetryGRPCServer::Services
{
public:
    Services(IServer & server, std::optional<StorageID> logs, OpenTelemetry::MetricsTargetStreams metrics, std::optional<StorageID> trace)
        : logs_service(server, std::move(logs)), metrics_service(server, std::move(metrics)), trace_service(server, std::move(trace))
    {
    }

    void registerTo(grpc::ServerBuilder & builder)
    {
        builder.RegisterService(&logs_service);
        builder.RegisterService(&metrics_service);
        builder.RegisterService(&trace_service);
    }

private:
    LogsServiceImpl logs_service;
    MetricsServiceImpl metrics_service;
    TraceServiceImpl trace_service;
};

OpenTelemetryGRPCServer::OpenTelemetryGRPCServer(
    IServer & iserver_,
    const Poco::Net::SocketAddress & address_to_listen_,
    String ssl_cert_file_,
    String ssl_key_file_,
    bool ssl_require_client_auth_,
    String ssl_ca_cert_file_,
    std::optional<StorageID> target_stream_logs,
    const OpenTelemetry::MetricsTargetStreams & target_stream_metrics,
    std::optional<StorageID> target_stream_trace)
    : iserver(iserver_)
    , address_to_listen(address_to_listen_)
    , ssl_cert_file(std::move(ssl_cert_file_))
    , ssl_key_file(std::move(ssl_key_file_))
    , ssl_require_client_auth(ssl_require_client_auth_)
    , ssl_ca_cert_file(std::move(ssl_ca_cert_file_))
    , services_holder(
          std::make_unique<Services>(iserver, std::move(target_stream_logs), target_stream_metrics, std::move(target_stream_trace)))
    , logger(getLogger("OpenTelemetryGRPCServer"))
{
}

OpenTelemetryGRPCServer::~OpenTelemetryGRPCServer()
{
    stop();
}

void OpenTelemetryGRPCServer::start()
{
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address_to_listen.toString(), makeCredentials());
    services_holder->registerTo(builder);
    grpc_server = builder.BuildAndStart();
    if (grpc_server == nullptr)
        throw DB::Exception(DB::ErrorCodes::NETWORK_ERROR, "Can't start grpc server, there is a port conflict");

    LOG_INFO(logger, "Server listening on {}", address_to_listen.toString());
}

void OpenTelemetryGRPCServer::stop()
{
    if (grpc_server)
    {
        grpc_server->Shutdown();
        grpc_server.reset();
        LOG_INFO(logger, "Server stopped");
    }
}

std::shared_ptr<grpc::ServerCredentials> OpenTelemetryGRPCServer::makeCredentials()
{
    auto enable_ssl = !ssl_key_file.empty() && !ssl_cert_file.empty();
    if (enable_ssl)
    {
#if USE_SSL
        auto read_file = [](const String & filepath) -> String {
            Poco::FileInputStream ifs(filepath);
            String res;
            Poco::StreamCopier::copyToString(ifs, res);
            return res;
        };

        grpc::SslServerCredentialsOptions options;
        grpc::SslServerCredentialsOptions::PemKeyCertPair key_cert_pair;
        key_cert_pair.private_key = read_file(ssl_key_file);
        key_cert_pair.cert_chain = read_file(ssl_cert_file);
        options.pem_key_cert_pairs.emplace_back(std::move(key_cert_pair));
        if (ssl_require_client_auth)
        {
            options.client_certificate_request = GRPC_SSL_REQUEST_AND_REQUIRE_CLIENT_CERTIFICATE_AND_VERIFY;
            if (!ssl_ca_cert_file.empty())
                options.pem_root_certs = read_file(ssl_ca_cert_file);
        }
        return grpc::SslServerCredentials(options);
#else
        throw DB::Exception(DB::ErrorCodes::SUPPORT_IS_DISABLED, "Can't use SSL in grpc, because timeplusd was built without SSL library");
#endif
    }
    return grpc::InsecureServerCredentials();
}

}

#endif
