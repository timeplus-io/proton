#pragma once

#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/ISchemaReader.h>
#include <Formats/FormatSettings.h>

namespace DB
{

/// Decodes each Kafka message by its own schema ID from Confluent Schema Registry,
/// then converts the decoded key/value pairs to JSON text stored in a single String column.
/// Used when consume_schema_strategy is RAW.
class RawConfluentRowInputFormat final : public IRowInputFormat
{
public:
    RawConfluentRowInputFormat(
        const Block & header_,
        ReadBuffer & in_,
        Params params_,
        const FormatSettings & format_settings_,
        const String & format_name_);
    String getName() const override { return "RawConfluentRowInputFormat"; }

    void resetParser() override;
    void setReadBuffer(ReadBuffer & buf) override;

private:
    bool readRow(MutableColumns & columns, RowReadExtension & ext) override;

    bool allowSyncAfterError() const override { return true; }
    void syncAfterError() override;

    bool readAvroRow(MutableColumns & columns);
    bool readProtobufRow(MutableColumns & columns);

    const FormatSettings format_settings;
    const String format_name;
};

}
