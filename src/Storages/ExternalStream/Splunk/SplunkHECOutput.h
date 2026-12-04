#pragma once

#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPHeaderEntries.h>
#include <Storages/ExternalStream/BatchConfiguration.h>
#include <Storages/ExternalStream/StorageExternalStreamImpl.h>


namespace DB::ExternalStream
{

class SplunkHECOutput final : public StorageExternalStreamImpl
{
public:
    SplunkHECOutput(
        StorageID storage_id,
        StorageInMemoryMetadata metadata,
        std::unique_ptr<ExternalStreamSettings> settings_,
        bool attach,
        ContextPtr context);

    void validate(const ContextPtr & context) const override;
    void validateSettings(const ExternalStreamSettingsPtr & new_settings, bool change_settings, const ContextPtr & context) const override;
    void validateColumns() const;

    void startup() override;

    String getName() const override { return "SplunkHECOutput"; }

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr &, ContextPtr context) override;

private:
    HTTPHeaderEntries headers;
    CompressionMethod compression_method;

    String ca_file;
    String key_file;

    /// Stream level settings, can be overrided on queries
    const ConnectionTimeouts timeouts;
    BatchConfiguration batch_config;
};

}
