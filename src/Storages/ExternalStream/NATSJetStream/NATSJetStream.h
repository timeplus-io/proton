#pragma once

#include "config.h"

#if USE_NATSIO

#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/ExternalStreamSettings.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>
#include <Storages/SeekToInfo.h>
#include <Common/Logger.h>

#include <nats.h>

#include <mutex>
#include <optional>


namespace DB
{

namespace ExternalStream
{

class NATSJetStreamSource;

class NATSJetStream final : public StorageExternalStreamImpl
{
    friend class NATSJetStreamSource;

public:
    NATSJetStream(
        StorageID storage_id,
        StorageInMemoryMetadata metadata,
        ExternalStreamSettingsPtr settings_,
        ExternalStreamCounterPtr counter,
        ContextPtr context);

    ~NATSJetStream() override;

    void validate(const ContextPtr & context) const override;
    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;
    void validateColumns() const;
    static void validateJetStream(const ExternalStreamSettingsPtr & settings_);

    String getName() const override { return "NATSJetStreamExternalStream"; }

    void shutdown(bool dropping) override;

    NamesAndTypesList getVirtuals() const override;
    std::optional<String> preferredColumn() const override;
    std::optional<UInt64> totalRows(const Settings &) const override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context) override;

    bool supportsSubcolumns() const override { return true; }

    /// Accessors used by source/sink
    const String & getUrl() const { return settings->url.value; }
    const String & getStreamName() const { return settings->stream_name.value; }
    const String & getSubject() const { return settings->subject.value; }
    bool produceOneMessagePerRow() const { return settings->one_message_per_row.value; }
    UInt64 stallTimeoutMs() const { return settings->consumer_stall_timeout_ms.value.totalMilliseconds(); }

    natsConnection * getConnection();

    /// Creates a pull subscription. Caller owns the result.
    natsSubscription * createPullSubscription(const SeekToInfo & seek_to_info);

    std::pair<Int64, Int64> getWatermarkOffsets() const;

private:
    Pipe read(
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    void connect();
    void disconnect();

    void cacheVirtualColumnNamesAndTypes();

    static natsOptions * createConnectionOptions(const ExternalStreamSettingsPtr & settings_);

    natsConnection * connection = nullptr;
    jsCtx * js_context = nullptr;
    mutable std::mutex connection_mutex;

    NamesAndTypesList virtual_column_names_and_types;

    ExternalStreamCounterPtr external_stream_counter;
};

}

}

#endif
