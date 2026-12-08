#pragma once

#include "config.h"

#if USE_NATSIO

#include <Processors/Executors/MessageQueueFormatExecutor.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Storages/ExternalStream/ExternalStreamCounter.h>

#include <nats.h>

#include <atomic>

namespace DB::ExternalStream
{

class NATSJetStream;

class NATSJetStreamSink final : public SinkToStorage
{
public:
    NATSJetStreamSink(
        NATSJetStream & storage,
        const Block & header,
        ExternalStreamCounterPtr external_stream_counter_,
        LoggerPtr logger_,
        ContextPtr context);

    ~NATSJetStreamSink() override;

    String getName() const override { return "NATSJetStreamSink"; }

    void consume(Chunk chunk) override;
    void onFinish() override;
    void doCheckpoint(CheckpointContextPtr) override;

private:
    void sendMessage(const String & message, ColumnPtr subject_col, ColumnPtr headers_col);

    /// Callback for async publish acknowledgments (invoked from NATS library thread)
    static void onPubAck(jsCtx * js, natsMsg * msg, jsPubAck * pa, jsPubAckErr * pae, void * closure);
    void onPubAck(jsPubAck * pa, jsPubAckErr * pae);

    /// Per-sink JetStream context with async ack handler. Owned and destroyed by this sink.
    jsCtx * js_context = nullptr;
    String subject;

    std::optional<size_t> subject_column_pos;
    std::optional<size_t> headers_column_pos;

    bool one_message_per_row{false};

    std::unique_ptr<MessageQueueFormatExecutor> format_executor;

    size_t current_batch_row{0};

    struct State
    {
        std::atomic_size_t outstanding{0};
        std::atomic_size_t acked{0};
        std::atomic_size_t error_count{0};
        std::atomic_int32_t last_error_code{0};

        void reset();
    };

    State state;

    size_t outstandingMessages() const noexcept { return state.outstanding - (state.acked + state.error_count); }

    UInt64 flush_timeout_ms{0};
    UInt64 checkpoint_timeout_ms{0};
    std::atomic_flag is_finished{false};

    ExternalStreamCounterPtr external_stream_counter;
    LoggerPtr logger;
};

}

#endif
