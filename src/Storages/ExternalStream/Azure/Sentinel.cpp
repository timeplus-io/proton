#include <Storages/ExternalStream/Azure/Sentinel.h>

#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
#include <Storages/ExternalStream/Azure/AzureTokenProvider.h>
#include <Storages/ExternalStream/HTTP/HTTPConfiguration.h>
#include <Storages/ExternalStream/HTTP/HTTPSink.h>


namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_SETTING_VALUE;
}

namespace
{

/// Copied from Storages/ExternalStream/HTTP/HTTP.cpp
ConnectionTimeouts getHTTPTimeouts(ContextPtr context)
{
    auto http_keepalive_timeout
        = !context->getSettingsRef().http_keep_alive_timeout.changed && context->getConfigRef().has("keep_alive_timeout")
        ? context->getConfigRef().getUInt("keep_alive_timeout")
        : context->getSettingsRef().http_keep_alive_timeout.value.seconds();

    return ConnectionTimeouts::getHTTPTimeouts(context->getSettingsRef(), {http_keepalive_timeout, 0});
}

}

namespace ExternalStream
{

MicrosoftSentinel::MicrosoftSentinel(
    StorageID storage_id,
    StorageInMemoryMetadata metadata,
    std::unique_ptr<ExternalStreamSettings> settings_,
    bool /*attach*/,
    ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(metadata), std::move(settings_), context)
    , timeouts(getHTTPTimeouts(context))
{
    compression_method = chooseCompressionMethod(/*path=*/"", settings->compression_method);
    batch_config.loadFromContext(context);

    /// https://learn.microsoft.com/en-us/rest/api/ingestion/upload/upload?view=rest-ingestion-2023-01-01&tabs=HTTP
    if (!settings->url.value.empty())
        url = settings->url.value;
    else
        url = fmt::format(
            "{}/datacollectionRules/{}/streams/{}?api-version=2023-01-01",
            settings->data_collection_endpoint.value,
            settings->data_collection_rule_id.value,
            settings->stream_name.value);

    headers.emplace_back("Content-Type", "application/json");

    token_provider = std::make_shared<AzureTokenProvider>(
        settings->login_url.value, settings->oauth_secret.value, settings->client_id.value, settings->scope.value);

    LOG_DEBUG(logger, "Created: url={}", url);
}

void MicrosoftSentinel::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool /*change_settings*/, const ContextPtr & /*context*/) const
{
    if (new_settings->url.value.empty())
    {
        if (new_settings->data_collection_endpoint.value.empty())
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `data_collection_endpoint` cannot be empty when `url` is not set");

        if (new_settings->data_collection_rule_id.value.empty())
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `data_collection_rule_id` cannot be empty when `url` is not set");

        if (new_settings->stream_name.value.empty())
            throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `stream_name` cannot be empty when `url` is not set");
    }

    if (new_settings->login_url.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `login_url` is required for authentication");

    if (new_settings->oauth_secret.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `oauth_secret` is required for authentication");

    if (new_settings->client_id.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `client_id` is required for authentication");

    if (new_settings->scope.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `scope` is required for authentication");

    auto new_compression_method = chooseCompressionMethod(/*path=*/"", new_settings->compression_method);
    if (new_compression_method != CompressionMethod::None && new_compression_method != CompressionMethod::Gzip)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `compression_method` should be none or gzip");
}

SinkToStoragePtr MicrosoftSentinel::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context)
{
    auto format_settings = getFormatSettings(query_context);
    format_settings.json.array_of_rows = true;
    format_settings.date_time_output_format = FormatSettings::DateTimeOutputFormat::ISO;

    HTTPConfiguration config{
        .uri = url,
        .http_method = Poco::Net::HTTPRequest::HTTP_POST,
        .headers = headers,
        .ca_cert_file = "",
        .client_key_file = "",
        .insecure_connection = settings->skip_ssl_cert_check,
        .format = "JSONEachRow",
        .format_settings = std::move(format_settings),
        .compression_method = compression_method,
        .use_chunked_transfer_encoding = false,
        .timeouts = timeouts.copyAndUpdateHTTPTimeouts(query_context->getSettingsRef())};

    return std::make_shared<HTTPSink>(
        std::move(config),
        metadata_snapshot->getSampleBlock(),
        batch_config.copyAndUpdateFromContext(query_context),
        token_provider,
        query_context);
}

}
}
