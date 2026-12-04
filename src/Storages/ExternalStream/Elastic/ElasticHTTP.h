#pragma once

#include <Server/IServer.h>
#include <Server/ProtocolServerAdapter.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>
#include <Common/Exception.h>
#include "Interpreters/Context_fwd.h"

#include <Poco/Util/LayeredConfiguration.h>

namespace DB::ExternalStream
{

/// ElasticHTTP external stream starts a server to handle Elasticsearch Bulk API requests.
class ElasticHTTP : public StorageExternalStreamImpl, public IServer
{
public:
    ElasticHTTP(
        StorageID storage_id,
        StorageInMemoryMetadata storage_metadata,
        ExternalStreamSettingsPtr settings_,
        bool attach,
        ContextPtr context);

    ~ElasticHTTP() override;

    void validate(const ContextPtr & context) const override;
    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

    String getName() const override { return "ElasticHTTP"; }

    std::vector<StorageID> getTargetTables() const override
    {
        if (settings->target_stream.value.empty())
            return {};
        try
        {
            return {parseStreamName(settings->target_stream.value, global_context)};
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
            return {};
        }
    }

    void startup() override;
    void shutdown(bool dropping) override;

    /// IServer interface
    Poco::Util::LayeredConfiguration & config() const override;
    Poco::Logger & logger() const override { return *StorageExternalStreamImpl::logger; }
    ContextMutablePtr context() const override { return global_context; }
    bool isCancelled() const override { return is_shutdown.test(); }

    const StorageID & getTargetStorageID();
    void validateTargetStream(const ContextPtr & context) const;
    bool hasDefaultID() const { return has_default_id; }

private:
    void run();

    ContextMutablePtr global_context;
    std::atomic_flag is_shutdown;

    std::unique_ptr<Poco::ThreadPool> server_pool;
    std::unique_ptr<ProtocolServerAdapter> server;

    std::optional<StorageID> target_storage_id;
    bool has_default_id = false;
};

}
