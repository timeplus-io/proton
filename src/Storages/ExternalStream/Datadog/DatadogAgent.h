#pragma once

#include <Server/IServer.h>
#include <Server/ProtocolServerAdapter.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>


namespace DB::ExternalStream
{

enum class DDADataType : uint8_t
{
    Metric = 0,
    Process = 1,
    Log = 2
};

/// DatadogAgent external stream starts a server to handle Datadog Agent requests according to external stream settings.
class DatadogAgent : public StorageExternalStreamImpl, public IServer
{
public:
    DatadogAgent(
        StorageID storage_id,
        StorageInMemoryMetadata storage_metadata,
        ExternalStreamSettingsPtr settings_,
        bool attach,
        ContextPtr context);

    ~DatadogAgent() override;

    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

    String getName() const override { return "DatadogAgent"; }

    std::vector<StorageID> getTargetTables() const override;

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

    /// TODO: consider to move the target stream things to DDAHandler
    StoragePtr getTargetStream(const enum DDADataType data_type) const;

private:
    void run();

    static void validateMetricStream(const StorageID & target_storage_id, const ContextPtr & context);
    static void validateLogStream(const StorageID & target_storage_id, const ContextPtr & context);
    static void validateProcessStream(const StorageID & target_storage_id, const ContextPtr & context);

    ContextMutablePtr global_context;

    std::atomic_flag is_shutdown;

    std::unique_ptr<Poco::ThreadPool> server_pool;
    std::unique_ptr<ProtocolServerAdapter> server;
};

}
