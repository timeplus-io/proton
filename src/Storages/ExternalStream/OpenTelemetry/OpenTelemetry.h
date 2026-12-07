#pragma once

#include <Server/IServer.h>
#include <Server/OpenTelemetry/Common.h>
#include <Server/ProtocolServerAdapter.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>


namespace DB::ExternalStream
{

class OpenTelemetry : public StorageExternalStreamImpl, public IServer
{
public:
    OpenTelemetry(
        StorageID storage_id,
        StorageInMemoryMetadata storage_metadata,
        ExternalStreamSettingsPtr settings_,
        bool attach,
        ContextPtr context);

    ~OpenTelemetry() override;

    void validate(const ContextPtr & context) const override;
    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

    String getName() const override { return "OpenTelemetryInput"; }

    std::vector<StorageID> getTargetTables() const override
    {
        std::vector<StorageID> targets;
        for (const auto & target_stream :
             {logs_target_stream,
              metrics_target_streams.gauge,
              metrics_target_streams.sum,
              metrics_target_streams.histogram,
              metrics_target_streams.exponential_histogram,
              metrics_target_streams.summary,
              traces_target_stream})
        {
            if (target_stream)
                targets.push_back(*target_stream);
        }
        return targets;
    }

    void startup() override;
    void shutdown(bool dropping) override;

    /// IServer interface: starts
    /// Returns the application's configuration.
    Poco::Util::LayeredConfiguration & config() const override;

    /// Returns the application's logger.
    Poco::Logger & logger() const override { return *StorageExternalStreamImpl::logger; }

    /// Returns global application's context.
    ContextMutablePtr context() const override { return global_context; }

    /// Returns true if shutdown signaled.
    bool isCancelled() const override { return is_shutdown.test(); }
    /// IServer interface: ends

private:
    void validateTargetStreams(const ContextPtr & context) const;

    void run();

#if USE_GRPC
    void createGRPCServer();
#else
    [[noreturn]] void createGRPCServer();
#endif

    void createHTTPServer();

    ContextMutablePtr global_context;

    std::atomic_flag is_shutdown;

    std::unique_ptr<Poco::ThreadPool> server_pool;
    std::unique_ptr<ProtocolServerAdapter> server;

    std::optional<StorageID> logs_target_stream;
    DB::OpenTelemetry::MetricsTargetStreams metrics_target_streams;
    std::optional<StorageID> traces_target_stream;
};

}
