#pragma once

#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>
#include <Storages/ExternalStream/Netflow/NetflowUDPListener.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>

#include <Cluster/Common/TimeWheel/TimerTask.h>
#include <ExternalProtocols/Netflow/EventSink.h>
#include <ExternalProtocols/Netflow/NetflowHandler.h>
#include <ExternalProtocols/Netflow/TemplateCache.h>
#include <Server/IServer.h>

#include <Poco/Util/LayeredConfiguration.h>


namespace DB
{

namespace Netflow
{
class NetflowAccessFilter;
}

namespace ExternalStream
{

/// NetFlow External Stream - push-based NetFlow/IPFIX ingestion over UDP
class Netflow final : public StorageExternalStreamImpl, public IServer
{
public:
    Netflow(
        StorageID storage_id,
        StorageInMemoryMetadata metadata,
        std::unique_ptr<ExternalStreamSettings> settings_,
        bool attach,
        ContextPtr context);

    ~Netflow() override;

    String getName() const override { return "Netflow"; }

    std::vector<StorageID> getTargetTables() const override
    {
        return target_storage ? std::vector<StorageID>{target_storage->getStorageID()} : std::vector<StorageID>{};
    }

    void startup() override;
    void shutdown(bool dropping) override;

    /// IServer interface implementation
    Poco::Util::LayeredConfiguration & config() const override;
    Poco::Logger & logger() const override { return *StorageExternalStreamImpl::logger; }
    ContextMutablePtr context() const override { return global_context; }
    bool isCancelled() const override { return is_shutdown.test(); }

    void validate(const ContextPtr & context) const override;
    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

private:
    void applyNetflowDefaults();
    void validateTargetStream() const;
    void startUDPListener();
    void startStatsLogging();
    void stopStatsLogging();
    void logStats();
    void checkPortAvailability() const;
    void registerPorts();
    void deregisterPorts();
    DB::Netflow::NetflowInputConfigPtr buildNetflowConfig() const;

    ContextMutablePtr global_context;
    std::atomic_flag is_shutdown = ATOMIC_FLAG_INIT;

    std::unique_ptr<DB::Netflow::NetflowUDPListener> udp_listener;

    StoragePtr target_storage;
    Block target_header;

    DB::Netflow::NetflowInputConfigPtr netflow_config;
    std::shared_ptr<DB::Netflow::NetflowAccessFilter> access_filter;
    std::shared_ptr<DB::Netflow::TemplateCache> template_cache;

    ExternalStreamCounterPtr counter;
    std::shared_ptr<DB::Netflow::EventSink> event_sink;
    std::shared_ptr<DB::Netflow::NetflowHandler> netflow_handler;

    std::atomic<UInt64> since_start_received{0};
    std::atomic<UInt64> since_start_dropped{0};
    std::atomic<UInt64> since_start_parse_errors{0};
    std::atomic<UInt64> since_start_read_bytes{0};
    std::atomic<UInt64> since_start_inserted_rows{0};
    std::atomic<UInt64> since_start_insert_failed_rows{0};
    std::atomic<UInt64> since_start_batch_flushes{0};

    cluster::TimerTaskEntryPtr stats_timer_task;
    cluster::TimerTaskEntryPtr template_cleanup_task;

    void startTemplateCleanup();
    void stopTemplateCleanup();
};

}

}
