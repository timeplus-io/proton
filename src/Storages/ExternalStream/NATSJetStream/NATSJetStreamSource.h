#pragma once

#include "config.h"

#if USE_NATSIO

#include <Processors/Streaming/ISource.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>
#include <Storages/ExternalStream/ExternalStreamSource.h>
#include <Storages/SeekToInfo.h>
#include <Common/Stopwatch.h>

#include <nats.h>

#include <limits>


namespace DB::ExternalStream
{

class NATSJetStream;

class NATSJetStreamSource final : public Streaming::ISource, public ExternalStreamSource
{
public:
    NATSJetStreamSource(
        const Block & header_,
        const StorageSnapshotPtr & storage_snapshot_,
        bool is_streaming_,
        const String & data_format_,
        const FormatSettings & format_settings,
        SeekToInfoPtr seek_to_info_,
        std::shared_ptr<NATSJetStream> storage_,
        size_t max_block_size_,
        UInt64 stall_timeout_ms,
        ExternalStreamCounterPtr counter,
        LoggerPtr logger_,
        const ContextPtr & context_);

    ~NATSJetStreamSource() override;

    String getName() const override { return "NATSJetStreamSource"; }

    std::pair<Int64, Int64> sequenceRange() const override;

    Chunk generate() override;

private:
    class StallDetector
    {
    public:
        StallDetector(UInt64 timeout_ms_, LoggerPtr logger_);

        void checkAndHandleStall(NATSJetStreamSource & source);
        void onProgress();
        void reset();

    private:
        UInt64 timeout_ms{0};
        Int64 recorded_last_processed_sn{-1};
        Stopwatch timer;
        Stopwatch caught_up_timer;
        LoggerPtr logger;
    };

    void parseMessage(natsMsg * msg);

    /// Parse messages in batch, returns number of rows parsed
    size_t parseMessagesInBatch(const std::vector<natsMsg *> & messages);
    /// Generate virtual columns for messages
    MutableColumns generateVirtualColumns(const std::vector<natsMsg *> & messages);

    void doCheckpoint(CheckpointContextPtr ckpt_ctx_) override;
    void doRecover(CheckpointContextPtr ckpt_ctx_) override;
    void doResetStartSN(Int64 sn) override;

    Strings doFetchData(const Streaming::SequenceRange &) override;

    void getPhysicalHeader() override;

    std::vector<std::function<Field(natsMsg *)>> virtual_col_value_functions;
    std::vector<DataTypePtr> virtual_col_types;

    Int32 record_consume_timeout_ms{100};
    UInt64 generate_batch_count{1000};

    std::shared_ptr<NATSJetStream> storage;
    natsSubscription * subscription = nullptr;

    SeekToInfoPtr seek_to_info;
    String current_subject;

    bool ignore_format_errors = false;
    std::optional<Exception> consume_exception;

    std::shared_ptr<StreamingFormatExecutor> format_executor;
    std::shared_ptr<StreamingFormatExecutor> format_batch_executor;

    String data_format;
    /// Buffer to concatenate messages for batch parse
    std::string batch_buffer;

    MutableColumns current_batch;

    std::atomic_flag start_consume_flag;
    bool reached_the_end{false};
    Int64 high_watermark{std::numeric_limits<Int64>::max()};

    StallDetector stall_detector;

    ExternalStreamCounterPtr external_stream_counter;
};

}

#endif
