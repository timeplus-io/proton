#pragma once

#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>
#include <Storages/ExternalStream/Syslog/SyslogInputConfig.h>
#include <Storages/ExternalStream/Syslog/SyslogUDPListener.h>

#include <Cluster/Common/TimeWheel/TimerTask.h>
#include <ExternalProtocols/Syslog/SyslogHandler.h>
#include <ExternalProtocols/Syslog/SyslogTypes.h>
#include <Server/IServer.h>
#include <Server/ProtocolServerAdapter.h>

#include <Poco/Util/LayeredConfiguration.h>


namespace Poco
{
class ThreadPool;
}

namespace DB
{

namespace Syslog
{
class SyslogAccessFilter;
class EventSink;
}

namespace ExternalStream
{
/// Syslog External Stream - push-based syslog ingestion over UDP/TCP
/// Supports RFC 3164 (BSD syslog) and RFC 5424 (modern syslog) message formats
/// with optional TLS encryption for TCP connections
class Syslog final : public StorageExternalStreamImpl, public IServer
{
public:
    /// Constructor validates settings and target stream when attach=false
    /// \param storage_id Storage identifier
    /// \param metadata Storage metadata
    /// \param settings_ External stream settings
    /// \param attach True if attaching existing stream (skip validation)
    /// \param context Query context
    Syslog(
        StorageID storage_id,
        StorageInMemoryMetadata metadata,
        std::unique_ptr<ExternalStreamSettings> settings_,
        bool attach,
        ContextPtr context);

    ~Syslog() override;

    String getName() const override { return "Syslog"; }

    std::vector<StorageID> getTargetTables() const override { return std::vector<StorageID>{target_storage->getStorageID()}; }

    void startup() override;
    void shutdown(bool dropping) override;

    /// IServer interface implementation
    /// IServer interface implementation

    /// Returns a dummy LayeredConfiguration (same pattern as SplunkS2S)
    Poco::Util::LayeredConfiguration & config() const override;

    /// Returns the stream's logger instance
    Poco::Logger & logger() const override { return *StorageExternalStreamImpl::logger; }

    /// Returns the global context stored during construction
    ContextMutablePtr context() const override { return global_context; }

    /// Returns true if shutdown has been signaled via is_shutdown flag
    bool isCancelled() const override { return is_shutdown.test(); }

    void ingestMessage(DB::Syslog::ParsedMessage && msg, const String & source_ip, UInt16 source_port, bool is_udp);

    ExternalStreamCounterPtr getCounter() const { return counter; }
    DB::Syslog::SyslogInputConfigPtr getSyslogConfig() const { return syslog_config; }
    bool isIPAllowed(const String & ip) const;
    bool isIPDenied(const String & ip) const;
    bool tlsEnabled() const;

    bool tryAcquireConnection(const String & ip);
    void releaseConnection(const String & ip);

    void validate(const ContextPtr & context) const override;
    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

private:
    void applySyslogDefaults();
    void validateTargetStream() const;
    void startUDPListener();
    void startTCPListener();
    void startStatsLogging();
    void stopStatsLogging();
    void logStats();
    void checkPortAvailability() const;
    void registerPorts();
    void deregisterPorts();
    DB::Syslog::SyslogInputConfigPtr buildSyslogConfig() const;

    ContextMutablePtr global_context;
    std::atomic_flag is_shutdown = ATOMIC_FLAG_INIT;

    std::unique_ptr<Poco::ThreadPool> tcp_server_pool;
    std::unique_ptr<ProtocolServerAdapter> tcp_server;
    std::unique_ptr<DB::Syslog::SyslogUDPListener> udp_listener;

    StoragePtr target_storage;
    Block target_header;

    DB::Syslog::SyslogInputConfigPtr syslog_config;
    std::shared_ptr<DB::Syslog::SyslogAccessFilter> access_filter;

    ExternalStreamCounterPtr counter;
    std::shared_ptr<DB::Syslog::EventSink> event_sink;
    std::shared_ptr<DB::Syslog::SyslogHandler> syslog_handler;

    /// Since-start cumulative counters for stats logging (since this Syslog external stream instance started).
    std::atomic<UInt64> since_start_received{0};
    std::atomic<UInt64> since_start_dropped{0};
    std::atomic<UInt64> since_start_parse_errors{0};
    std::atomic<UInt64> since_start_read_bytes{0};
    std::atomic<UInt64> since_start_inserted_rows{0};
    std::atomic<UInt64> since_start_insert_failed_rows{0};
    std::atomic<UInt64> since_start_batch_flushes{0};

    cluster::TimerTaskEntryPtr stats_timer_task;
};

}
}
