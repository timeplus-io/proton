#pragma once

#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPHeaderEntries.h>
#include <Storages/ExternalStream/BatchConfiguration.h>
#include <Storages/ExternalStream/HTTP/TokenProvider.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>


namespace DB::ExternalStream
{

class MicrosoftSentinel final : public StorageExternalStreamImpl
{
public:
    MicrosoftSentinel(
        StorageID storage_id,
        StorageInMemoryMetadata metadata,
        std::unique_ptr<ExternalStreamSettings> settings_,
        bool attach,
        ContextPtr context);

    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;

    String getName() const override { return "MicrosoftSentinel"; }

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr &, ContextPtr context) override;

private:
    String url;
    HTTPHeaderEntries headers;
    CompressionMethod compression_method;

    /// Stream level settings, can be overrided on queries
    const ConnectionTimeouts timeouts;
    BatchConfiguration batch_config;

    std::shared_ptr<TokenProvider> token_provider;
};

}
