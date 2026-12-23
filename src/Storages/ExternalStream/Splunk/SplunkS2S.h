#pragma once

#include <IO/ConnectionTimeouts.h>
#include <Server/IServer.h>
#include <Server/ProtocolServerAdapter.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>
#include <Poco/Util/LayeredConfiguration.h>

namespace DB
{

namespace SPLK
{
struct S2SV4InputConfig;
using S2SV4InputConfigPtr = std::shared_ptr<S2SV4InputConfig>;
}

namespace ExternalStream
{

class SplunkS2S final : public StorageExternalStreamImpl, public IServer
{
public:
    SplunkS2S(
        StorageID storage_id,
        StorageInMemoryMetadata metadata,
        std::unique_ptr<ExternalStreamSettings> settings_,
        bool attach,
        ContextPtr context);

    ~SplunkS2S() override;

    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

    String getName() const override { return "SplunkS2S"; }

    std::vector<StorageID> getTargetTables() const override
    {
        return target_storage ? std::vector<StorageID>{*target_storage} : std::vector<StorageID>{};
    }

    void startup() override;
    void shutdown(bool dropping) override;

    /// IServer interface

    /// Returns the application's configuration.
    Poco::Util::LayeredConfiguration & config() const override;

    /// Returns the application's logger.
    Poco::Logger & logger() const override { return *StorageExternalStreamImpl::logger; }

    /// Returns global application's context.
    ContextMutablePtr context() const override { return global_context; }

    /// Returns true if shutdown signaled.
    bool isCancelled() const override { return is_shutdown.test(); }

private:
    void run();

    SPLK::S2SV4InputConfigPtr getS2SConfig() const;

private:
    ContextMutablePtr global_context;

    std::atomic_flag is_shutdown;

    std::unique_ptr<Poco::ThreadPool> server_pool;
    std::unique_ptr<ProtocolServerAdapter> server;

    std::optional<StorageID> target_storage;
};

}

}
