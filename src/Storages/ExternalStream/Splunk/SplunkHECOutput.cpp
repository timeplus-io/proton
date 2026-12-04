#include <Storages/ExternalStream/Splunk/SplunkHECOutput.h>

#include <Columns/ColumnString.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/IDataType.h>
#include <IO/HTTPCommon.h>
#include <IO/WriteBufferFromFile.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ExternalStream/HTTP/HTTPConfiguration.h>
#include <Storages/ExternalStream/HTTP/HTTPSink.h>
#include "Storages/ExternalStream/StorageExternalStreamImpl.h"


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

SplunkHECOutput::SplunkHECOutput(
    StorageID storage_id,
    StorageInMemoryMetadata metadata,
    std::unique_ptr<ExternalStreamSettings> settings_,
    bool /*attach*/,
    ContextPtr context)
    : StorageExternalStreamImpl(std::move(storage_id), std::move(metadata), std::move(settings_), context)
    , timeouts(getHTTPTimeouts(context))
{
    batch_config.loadFromContext(context);

    /// HEC token
    headers.emplace_back(
        "Authorization", fmt::format("{} {}", !settings->token_type.value.empty() ? settings->token_type.value : "Splunk", settings->token.value));
}

void SplunkHECOutput::validate(const ContextPtr & context) const
{
    validateSettings(settings, false, context);
    validateColumns();
}

void SplunkHECOutput::validateSettings(const ExternalStreamSettingsPtr & new_settings, bool, const ContextPtr &) const
{
    auto new_url = new_settings->url.value;
    /// Endpoint: http://host:8088/services/collector/event
    if (new_url.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `url` cannot be empty");

    if (!new_url.ends_with("/services/collector/event"))
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `url` should ends with `/services/collector/event`");

    auto new_compression_method = CompressionMethod::None;
    if (new_settings->compression_method.changed)
        new_compression_method = chooseCompressionMethod(/*path=*/"", new_settings->compression_method);

    if (new_compression_method != CompressionMethod::None && new_compression_method != CompressionMethod::Gzip)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Only support Gzip compression method");

    if (new_settings->token.value.empty())
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Setting `token` cannot be empty");
}

void SplunkHECOutput::validateColumns() const
{
    /// Validate columns name and type
    /// https://help.splunk.com/en/splunk-enterprise/get-started/get-data-in/9.4/get-data-with-http-event-collector/format-events-for-http-event-collector
    bool has_event_column = false;
    for (const auto & name_and_type : getInMemoryMetadata().getColumns().getAllPhysical())
    {
        const auto & name = name_and_type.name;
        const auto & type = name_and_type.type;
        if (name == "event")
        {
            has_event_column = true;
            if (!isStringOrFixedString(type))
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Column `event` is not string or fixed_string type");
        }
        else if (name == "host" || name == "source" || name == "sourcetype" || name == "index")
        {
            if (!isStringOrFixedString(removeNullable(type)))
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Column `{}` is not string or fixed_string type", name);
        }
        else if (name == "time")
        {
            if (!isDateTimeOrDateTime64(removeNullable(type)))
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Column `time` is not datetime type");
        }
        else if (name == "fields")
        {
            if (!isMap(type))
                throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Column `fields` is not map type");
        }
        else
        {
            throw Exception(
                ErrorCodes::INVALID_SETTING_VALUE,
                "Only columns [`event`, `time`, `host`, `source`, `sourcetype`, `index`, `fields`] are supported");
        }
    }

    if (!has_event_column)
        throw Exception(ErrorCodes::INVALID_SETTING_VALUE, "Required string column `event` is not defined");
}

void SplunkHECOutput::startup()
{
    StorageExternalStreamImpl::startup();

    if (settings->compression_method.changed)
        compression_method = chooseCompressionMethod(/*path=*/"", settings->compression_method);
    else
        compression_method = CompressionMethod::None;

    if (auto ca_pem = settings->ssl_ca_pem.value; !ca_pem.empty())
    {
        ca_file = tmpdir / "ca.pem";
        WriteBufferFromFile out{ca_file};
        out.write(ca_pem.data(), ca_pem.size());
        out.close();
    }
    else if (!settings->ssl_ca_cert_file.value.empty())
    {
        ca_file = settings->ssl_ca_cert_file.value;
    }

    if (auto key_pem = settings->client_key.value; !key_pem.empty())
    {
        key_file = tmpdir / "key.pem";
        WriteBufferFromFile out{key_file};
        out.write(key_pem.data(), key_pem.size());
        out.close();
    }
}

SinkToStoragePtr SplunkHECOutput::write(const ASTPtr & /*query*/, const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context)
{
    HTTPConfiguration config{
        .uri = settings->url.value,
        .http_method = Poco::Net::HTTPRequest::HTTP_POST,
        .headers = headers,
        .ca_cert_file = ca_file,
        .client_key_file = key_file,
        .insecure_connection = settings->skip_ssl_cert_check,
        .format = "SplunkJSONEvent",
        .format_settings = getFormatSettings(query_context),
        .compression_method = compression_method,
        .use_chunked_transfer_encoding = settings->use_chunked_encoding.value,
        .timeouts = timeouts.copyAndUpdateHTTPTimeouts(query_context->getSettingsRef())};

    return std::make_shared<HTTPSink>(
        std::move(config), metadata_snapshot->getSampleBlock(), batch_config.copyAndUpdateFromContext(query_context), query_context);
}

}
}
