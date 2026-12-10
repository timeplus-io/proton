#include <Storages/ExternalStream/NATSJetStream/NATSJetStream.h>

#if USE_NATSIO

#include <Cluster/Common/Constants.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/ExternalStream/ExternalStreamTypes.h>
#include <Storages/ExternalStream/NATSJetStream/NATSJetStreamSink.h>
#include <Storages/ExternalStream/NATSJetStream/NATSJetStreamSource.h>
#include <Storages/SelectQueryInfo.h>
#include <base/scope_guard.h>
#include <Common/Exception.h>
#include <Common/ProtonCommon.h>
#include <Common/logger_useful.h>

#include <nats.h>

#include <memory>
#include <mutex>
#include <optional>


namespace DB
{

namespace ErrorCodes
{
extern const int CANNOT_CONNECT_SERVER;
extern const int ILLEGAL_COLUMN;
extern const int INVALID_SETTING_VALUE;
extern const int UNKNOWN_EXCEPTION;
extern const int UNSUPPORTED;
}

namespace
{

natsStatus nkeySignHandler(char ** /*customErrTxt*/, unsigned char ** signature, int * signatureLength, const char * nonce, void * closure)
{
    const char * seed = static_cast<const std::string *>(closure)->c_str();
    return nats_Sign(seed, nonce, signature, signatureLength);
}

void validateMessageKeyColumnType(const DataTypePtr & type)
{
    if (type->isNullable())
    {
        validateMessageKeyColumnType(static_cast<const DataTypeNullable &>(*type).getNestedType());
        return;
    }

    auto type_id = type->getTypeId();
    if (type_id != TypeIndex::String && type_id != TypeIndex::FixedString)
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "`_tp_message_key` column for NATS JetStream only supports String type (NATS subjects are strings), got {}",
            type->getName());
}

void validateMessageHeadersColumnType(const DataTypePtr & type)
{
    if (!WhichDataType{type}.isMap())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "`_tp_message_headers` column must have type of map(string, string)");

    const auto & map_type = dynamic_cast<const DataTypeMap &>(*type);
    if (!WhichDataType{map_type.getKeyType()}.isStringOrFixedString() || !WhichDataType{map_type.getValueType()}.isStringOrFixedString())
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "`_tp_message_headers` column must have type of map(string, string)");
}

} /// anonymous namespace

namespace ExternalStream
{

NATSJetStream::NATSJetStream(
    StorageID storage_id,
    StorageInMemoryMetadata metadata,
    ExternalStreamSettingsPtr settings_,
    ExternalStreamCounterPtr counter,
    ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(metadata), std::move(settings_), context)
    , external_stream_counter(std::move(counter))
{
    cacheVirtualColumnNamesAndTypes();
}

NATSJetStream::~NATSJetStream()
{
    try
    {
        disconnect();
    }
    catch (...)
    {
        tryLogCurrentException(logger, "Error during NATS JetStream cleanup");
    }
}

void NATSJetStream::validate(const ContextPtr & context) const
{
    validateColumns();
    validateSettings(settings, false, context);
}

void NATSJetStream::validateColumns() const
{
    const auto & columns = getInMemoryMetadataPtr()->getColumns();
    const bool has_event_time = columns.has(ProtonConsts::RESERVED_EVENT_TIME);
    const bool has_message_headers = columns.has(ProtonConsts::RESERVED_MESSAGE_HEADERS);
    const bool has_subject = columns.has("_nats_subject");

    if (has_event_time)
    {
        throw Exception(
            ErrorCodes::ILLEGAL_COLUMN,
            "Column `{}` is a reserved virtual column for NATS JetStream external stream and cannot be defined as a physical column",
            ProtonConsts::RESERVED_EVENT_TIME);
    }

    if (has_subject)
        validateMessageKeyColumnType(columns.getColumn({GetColumnsOptions::Kind::All}, "_nats_subject").type);

    if (has_message_headers)
        validateMessageHeadersColumnType(columns.getColumn({GetColumnsOptions::Kind::All}, ProtonConsts::RESERVED_MESSAGE_HEADERS).type);
}

void NATSJetStream::validateSettings(
    const ExternalStreamSettingsPtr & new_settings, bool /*change_settings*/, const ContextPtr & /*context*/) const
{
    assert(new_settings->type.value == ExternalStreamTypes::NATS_JETSTREAM);

    if (new_settings->url.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "NATS JetStream: 'url' cannot be empty");

    if (new_settings->stream_name.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "NATS JetStream: 'stream_name' cannot be empty");

    if (new_settings->subject.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "NATS JetStream: 'subject' cannot be empty");

    /// Only one auth mechanism at a time
    int auth_count = 0;
    if (!new_settings->username.value.empty() && !new_settings->password.value.empty())
        ++auth_count;
    if (!new_settings->token.value.empty())
        ++auth_count;
    if (!new_settings->nats_creds_file.value.empty())
        ++auth_count;
    if (!new_settings->nats_jwt.value.empty())
        ++auth_count;
    if (!new_settings->nats_nkey.value.empty())
        ++auth_count;

    if (auth_count > 1)
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "NATS JetStream: only one authentication method can be used at a time "
            "(username/password, token, NKey, credentials file, JWT string)");
    }

    if (!new_settings->nats_jwt.value.empty() && new_settings->nats_nkey_seed.value.empty())
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE,
            "NATS JetStream: 'nats_jwt' requires 'nats_nkey_seed' to be set");
    }

    if (!new_settings->nats_nkey.value.empty()
        && (new_settings->nats_nkey_seed.value.empty() && new_settings->nats_nkey_seed_file.value.empty()))
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE, "NATS JetStream: NKey requires either 'nats_nkey_seed' or 'nats_nkey_seed_file' to be set");
    }

    if ((new_settings->ssl_cert_file.value.empty()) != (new_settings->ssl_key_file.value.empty()))
    {
        throw Exception(
            ErrorCodes::INVALID_SETTING_VALUE, "NATS JetStream: 'ssl_cert_file' and 'ssl_key_file' must be used together for mTLS");
    }

    const auto & columns = getInMemoryMetadataPtr()->getColumns();
    const bool has_event_time = columns.has(ProtonConsts::RESERVED_EVENT_TIME);
    const bool has_message_key = columns.has(ProtonConsts::RESERVED_MESSAGE_KEY);
    const bool has_message_headers = columns.has(ProtonConsts::RESERVED_MESSAGE_HEADERS);

    /// When _tp_message_key, _tp_time, or _tp_message_headers is defined, one_message_per_row must be true
    if (has_event_time || has_message_key || has_message_headers)
    {
        if (new_settings->isChanged("one_message_per_row") && !new_settings->one_message_per_row)
        {
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "`one_message_per_row` cannot be set to `false` when the `{}` / `{}` / `{}` column is defined",
                ProtonConsts::RESERVED_EVENT_TIME,
                ProtonConsts::RESERVED_MESSAGE_KEY,
                ProtonConsts::RESERVED_MESSAGE_HEADERS);
        }
        // settings->set("one_message_per_row", true);
    }

    /// Connection to NATS server and check JetStream
    validateJetStream(new_settings);
}

void NATSJetStream::validateJetStream(const ExternalStreamSettingsPtr & settings_)
{
    natsOptions * opts = nullptr;
    natsConnection * local_connection = nullptr;
    jsCtx * js_context = nullptr;
    jsStreamInfo * stream_info = nullptr;

    SCOPE_EXIT({
        jsStreamInfo_Destroy(stream_info);
        jsCtx_Destroy(js_context);
        natsConnection_Destroy(local_connection);
        natsOptions_Destroy(opts);
    });

    opts = createConnectionOptions(settings_);

    if (auto status = natsConnection_Connect(&local_connection, opts); status != NATS_OK)
    {
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to connect to NATS server '{}': {}",
            settings_->url.value,
            natsStatus_GetText(status));
    }

    jsOptions js_opts;
    jsOptions_Init(&js_opts);

    if (auto status = natsConnection_JetStream(&js_context, local_connection, &js_opts); status != NATS_OK)
    {
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to create JetStream context on '{}': {}",
            settings_->url.value,
            natsStatus_GetText(status));
    }

    if (auto status = js_GetStreamInfo(&stream_info, js_context, settings_->stream_name.value.c_str(), &js_opts, nullptr);
        status != NATS_OK)
    {
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to get JetStream stream info for '{}' on '{}': {}",
            settings_->stream_name.value,
            settings_->url.value,
            natsStatus_GetText(status));
    }
}

natsOptions * NATSJetStream::createConnectionOptions(const ExternalStreamSettingsPtr & settings_)
{
    natsOptions * opts = nullptr;
    natsOptions_Create(&opts);

    const auto & url  = settings_->url.value;
    natsOptions_SetURL(opts, url.c_str());

    /// Reconnection settings
    natsOptions_SetMaxReconnect(opts, 10);
    natsOptions_SetReconnectWait(opts, 3000);

    /// Only one mechanism at a time
    const auto & username = settings_->username.value;
    const auto & password = settings_->password.value;
    const auto & token = settings_->token.value;
    const auto & creds = settings_->nats_creds_file.value;
    const auto & nkey_seed = settings_->nats_nkey_seed.value;
    const auto & nkey_seed_file = settings_->nats_nkey_seed_file.value;
    const auto & nkey = settings_->nats_nkey.value;
    const auto & jwt = settings_->nats_jwt.value;

    if (!username.empty() && !password.empty())
    {
        natsOptions_SetUserInfo(opts, username.c_str(), password.c_str());
    }
    else if (!token.empty())
    {
        natsOptions_SetToken(opts, token.c_str());
    }
    else if (!creds.empty())
    {
        natsOptions_SetUserCredentialsFromFiles(opts, creds.c_str(), nkey_seed_file.empty() ? nullptr : nkey_seed_file.c_str());
    }
    else if (!jwt.empty() && !nkey_seed.empty())
    {
        const std::string jwt_and_seed = fmt::format(
            "-----BEGIN NATS USER JWT-----\n{}\n------END NATS USER JWT------\n"
            "\n"
            "-----BEGIN USER NKEY SEED-----\n{}\n------END USER NKEY SEED------\n",
            jwt,
            nkey_seed);
        natsOptions_SetUserCredentialsFromMemory(opts, jwt_and_seed.c_str());
    }
    else if (!nkey.empty())
    {
        if (!settings_->nats_nkey_seed_file.value.empty())
            natsOptions_SetNKeyFromSeed(opts, nkey.c_str(), settings_->nats_nkey_seed_file.value.c_str());
        else if (!settings_->nats_nkey_seed.value.empty())
            natsOptions_SetNKey(opts, nkey.c_str(), nkeySignHandler, &settings_->nats_nkey_seed.value);
        else
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Seed is not set for NKeys authentication.");
    }

    /// TLS configuration
    bool use_tls = settings_->secure.value || url.starts_with("tls://");
    if (use_tls)
    {
        natsOptions_SetSecure(opts, true);

        const auto & ca_file   = settings_->ssl_ca_cert_file.value;
        const auto & cert_file = settings_->ssl_cert_file.value;
        const auto & key_file  = settings_->ssl_key_file.value;

        if (!ca_file.empty())
            natsOptions_LoadCATrustedCertificates(opts, ca_file.c_str());

        if (settings_->skip_ssl_cert_check.value)
            natsOptions_SkipServerVerification(opts, true);

        if (!cert_file.empty() && !key_file.empty())
            natsOptions_LoadCertificatesChain(opts, cert_file.c_str(), key_file.c_str());
    }

    return opts;
}

void NATSJetStream::connect()
{
    std::lock_guard lock(connection_mutex);

    if (connection != nullptr)
        return;

    natsOptions * opts = createConnectionOptions(settings);

    /// Reset when connection is lost.
    natsOptions_SetClosedCB(opts, [](natsConnection *, void * closure) {
        auto * self = static_cast<NATSJetStream *>(closure);
        std::lock_guard lk{self->connection_mutex};
        self->js_context = nullptr;
        self->connection = nullptr;
     }, this);

    natsStatus status = natsConnection_Connect(&connection, opts);
    natsOptions_Destroy(opts);

    if (status != NATS_OK)
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to connect to NATS server at {}: {}",
            getUrl(),
            natsStatus_GetText(status));

    jsOptions js_opts;
    jsOptions_Init(&js_opts);

    chassert(js_context == nullptr);
    status = natsConnection_JetStream(&js_context, connection, &js_opts);
    if (status != NATS_OK)
    {
        natsConnection_Destroy(connection);
        connection = nullptr;
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to create JetStream context on {}: {}",
            getUrl(),
            natsStatus_GetText(status));
    }

    LOG_INFO(logger, "Connected to NATS JetStream at {}", getUrl());
}

void NATSJetStream::disconnect()
{
    std::lock_guard lock(connection_mutex);

    if (js_context)
    {
        jsCtx_Destroy(js_context);
        js_context = nullptr;
    }

    if (connection)
    {
        natsConnection_Drain(connection);
        natsConnection_Destroy(connection);
        connection = nullptr;
    }
}

natsConnection * NATSJetStream::getConnection()
{
    std::lock_guard lock(connection_mutex);
    return connection;
}

natsSubscription * NATSJetStream::createPullSubscription(const SeekToInfo & seek_to_info)
{
    connect();

    jsSubOptions sub_opts;
    jsSubOptions_Init(&sub_opts);
    sub_opts.Stream = getStreamName().c_str();

    /// Configure consumer
    auto & consumer_cfg = sub_opts.Config;
    jsConsumerConfig_Init(&consumer_cfg);

    /// Requires no acks for delivered messages.
    consumer_cfg.AckPolicy = js_AckNone;

    /// Deliver policy - always use seek_to_info
    const auto & seek_points = seek_to_info.getSeekPoints();
    /// NATS JetStream only has one "shard" (subject), so we use the first seek point
    auto seek_point = seek_points.empty() ? 0 : seek_points[0];

    if (seek_to_info.isTimeBased())
    {
        /// Time-based seek: convert milliseconds to nanoseconds for NATS
        consumer_cfg.DeliverPolicy = js_DeliverByStartTime;
        consumer_cfg.OptStartTime = seek_point * 1'000'000; /// ms -> ns
    }
    else
    {
        /// Sequence-based seek
        if (seek_point == cluster::Constants::LatestSN)
        {
            consumer_cfg.DeliverPolicy = js_DeliverNew;
        }
        else if (seek_point == cluster::Constants::EarliestSN)
        {
            consumer_cfg.DeliverPolicy = js_DeliverAll;
        }
        else
        {
            /// Absolute sequence number
            consumer_cfg.DeliverPolicy = js_DeliverByStartSequence;
            consumer_cfg.OptStartSeq = static_cast<uint64_t>(seek_point);
        }
    }

    natsSubscription * subscription = nullptr;
    natsStatus status;
    {
        /// Hold the lock while accessing js_context to prevent use-after-free
        /// if disconnect() is called concurrently on another thread.
        std::lock_guard lock(connection_mutex);
        status = js_PullSubscribe(
            &subscription,
            js_context,
            getSubject().c_str(),
            /*durable=*/nullptr,
            /*jsOpts=*/nullptr,
            &sub_opts,
            /*errCode=*/nullptr);
    }

    if (status != NATS_OK)
        throw Exception(
            ErrorCodes::CANNOT_CONNECT_SERVER,
            "Failed to create JetStream pull subscription: stream='{}' subject='{}': {}",
            getStreamName(),
            getSubject(),
            natsStatus_GetText(status));

    return subscription;
}

void NATSJetStream::shutdown(bool /*dropping*/)
{
    LOG_INFO(logger, "NATS JetStream external stream shutting down: stream={}", getStreamName());
    disconnect();
}

NamesAndTypesList NATSJetStream::getVirtuals() const
{
    return virtual_column_names_and_types;
}

void NATSJetStream::cacheVirtualColumnNamesAndTypes()
{
    /// Standard virtual columns plus NATS-specific ones
    virtual_column_names_and_types.push_back(
        NameAndTypePair(ProtonConsts::RESERVED_APPEND_TIME, std::make_shared<DataTypeDateTime64>(3, "UTC")));
    virtual_column_names_and_types.push_back(
        NameAndTypePair(ProtonConsts::RESERVED_EVENT_TIME, std::make_shared<DataTypeDateTime64>(3, "UTC")));
    virtual_column_names_and_types.push_back(
        NameAndTypePair(ProtonConsts::RESERVED_PROCESS_TIME, std::make_shared<DataTypeDateTime64>(3, "UTC")));
    virtual_column_names_and_types.push_back(
        NameAndTypePair(ProtonConsts::RESERVED_SHARD, std::make_shared<DataTypeInt32>()));
    virtual_column_names_and_types.push_back(
        NameAndTypePair(ProtonConsts::RESERVED_EVENT_SEQUENCE_ID, std::make_shared<DataTypeInt64>()));
    DataTypes header_types{std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()};
    virtual_column_names_and_types.push_back(
        NameAndTypePair(ProtonConsts::RESERVED_MESSAGE_HEADERS, std::make_shared<DataTypeMap>(header_types)));

    /// NATS-specific virtual columns
    virtual_column_names_and_types.push_back(
        NameAndTypePair("_nats_subject", std::make_shared<DataTypeString>()));
}

std::optional<String> NATSJetStream::preferredColumn() const
{
    return ProtonConsts::RESERVED_EVENT_SEQUENCE_ID;
}

std::optional<UInt64> NATSJetStream::totalRows(const Settings &) const
{
    /// Only optimize trivial count when one message represents one row.
    if (!settings->one_message_per_row.value)
        return std::nullopt;

    auto marks = getWatermarkOffsets();
    if (marks.first > 0 && marks.second >= marks.first)
        return marks.second - marks.first + 1;

    return std::nullopt;
}

Pipe NATSJetStream::read(
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr query_context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t max_block_size,
    size_t /*num_streams*/)
{
    connect();

    Block header;
    if (!column_names.empty())
        header = storage_snapshot->getSampleBlockForColumns(column_names);
    else
        header = storage_snapshot->getSampleBlockForColumns({ProtonConsts::RESERVED_EVENT_SEQUENCE_ID});

    auto streaming = query_info.isStreaming();
    auto format_settings = getFormatSettings(query_context);

    auto seek_to_info = query_info.seek_to_info;
    /// seek_to defaults to 'latest' for streaming. In non-streaming case, 'earliest' is preferred.
    if (!streaming && seek_to_info->getSeekTo().empty())
        seek_to_info = std::make_shared<SeekToInfo>("earliest");

    auto this_ptr = std::static_pointer_cast<NATSJetStream>(shared_from_this());

    auto source = std::make_shared<NATSJetStreamSource>(
        header,
        storage_snapshot,
        streaming,
        dataFormat(),
        format_settings,
        seek_to_info,
        this_ptr,
        max_block_size,
        stallTimeoutMs(),
        external_stream_counter,
        logger,
        query_context);

    return Pipe{std::move(source)};
}

SinkToStoragePtr NATSJetStream::write(
    const ASTPtr & /*query*/,
    const StorageMetadataPtr & metadata_snapshot,
    ContextPtr query_context)
{
    connect();

    return std::make_shared<NATSJetStreamSink>(
        *this,
        metadata_snapshot->getSampleBlock(),
        external_stream_counter,
        logger,
        query_context);
}

std::pair<Int64, Int64> NATSJetStream::getWatermarkOffsets() const
{
    std::lock_guard lock(connection_mutex);
    if (connection == nullptr || js_context == nullptr)
        return {-1, -1};

    const auto & stream_name = settings->stream_name.value;
    jsStreamInfo * si = nullptr;
    SCOPE_EXIT(jsStreamInfo_Destroy(si));

    if (auto status = js_GetStreamInfo(&si, js_context, stream_name.c_str(), nullptr, nullptr); status != NATS_OK)
    {
        LOG_ERROR(logger, "Failed to get stream '{}' info: {}", stream_name, natsStatus_GetText(status));
        return {-1, -1};
    }

    return {si->State.FirstSeq, si->State.LastSeq};
}

} /// namespace ExternalStream

} /// namespace DB

#endif
