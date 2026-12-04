#pragma once

#include <Server/IServer.h>
#include <Server/ProtocolServerAdapter.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>


namespace DB::ExternalStream
{

/// SplunkHEC external stream starts a server to handle Splunk HEC requests according to external stream settings.
class SplunkHEC : public StorageExternalStreamImpl, public IServer
{
public:
    SplunkHEC(
        StorageID storage_id,
        StorageInMemoryMetadata storage_metadata,
        ExternalStreamSettingsPtr settings_,
        bool attach,
        ContextPtr context);

    ~SplunkHEC() override;

    String getName() const override { return "SplunkHEC"; }

    std::vector<StorageID> getTargetTables() const override
    {
        return target_storage_id ? std::vector<StorageID>{*target_storage_id} : std::vector<StorageID>{};
    }

    void startup() override;
    void shutdown(bool dropping) override;

    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context_) const override;

    /// IServer interface
    Poco::Util::LayeredConfiguration & config() const override;
    Poco::Logger & logger() const override { return *StorageExternalStreamImpl::logger; }
    ContextMutablePtr context() const override { return global_context; }
    bool isCancelled() const override { return is_shutdown.test(); }

    StoragePtr getTargetStream(const String & token, ContextPtr context) const;

private:
    void validateTargetStream(const StorageID & storage_id, const ContextPtr & context) const;

    void run();

    ContextMutablePtr global_context;

    std::atomic_flag is_shutdown;

    std::unique_ptr<Poco::ThreadPool> server_pool;
    std::unique_ptr<ProtocolServerAdapter> server;

    std::optional<StorageID> target_storage_id;
};

}
