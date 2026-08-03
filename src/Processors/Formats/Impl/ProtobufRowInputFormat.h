#pragma once

#include "config.h"

#if USE_PROTOBUF
#   include <Processors/Formats/IRowInputFormat.h>
#   include <Processors/Formats/ISchemaReader.h>
#   include <Processors/Formats/ISchemaWriter.h>
#   include <Formats/FormatSchemaInfo.h>
#   include <Formats/ProtobufSchemas.h>

/// proton: starts
#    include <Formats/KafkaSchemaRegistry.h>
/// proton: ends

namespace DB
{
class Block;
class ProtobufReader;
class ProtobufSerializer;
class ReadBuffer;

/** Stream designed to deserialize data from the google protobuf format.
  * One Protobuf message is parsed as one row of data.
  *
  * Input buffer may contain single protobuf message (use_length_delimiters_ = false),
  * or any number of messages (use_length_delimiters = true). In the second case
  * parser assumes messages are length-delimited according to documentation
  * https://github.com/protocolbuffers/protobuf/blob/master/src/google/protobuf/util/delimited_message_util.h
  * Parsing of the protobuf format requires the 'format_schema' setting to be set, e.g.
  * INSERT INTO table FORMAT Protobuf SETTINGS format_schema = 'schema:Message'
  * where schema is the name of "schema.proto" file specifying protobuf schema.
  */
class ProtobufRowInputFormat final : public IRowInputFormat
{
public:
    ProtobufRowInputFormat(
        ReadBuffer & in_,
        const Block & header_,
        const Params & params_,
        const ProtobufSchemaInfo & schema_info_,
        bool with_length_delimiter_,
        bool flatten_google_wrappers_,
        const String & google_protos_path);

    String getName() const override { return "ProtobufRowInputFormat"; }

    void setReadBuffer(ReadBuffer & in_) override;

private:
    bool readRow(MutableColumns & columns, RowReadExtension & row_read_extension) override;
    bool allowSyncAfterError() const override;
    void syncAfterError() override;

    bool supportsCountRows() const override { return true; }
    size_t countRows(size_t max_block_size) override;

    void createReaderAndSerializer();
    void destroyReaderAndSerializer();

    std::unique_ptr<ProtobufReader> reader;
    std::vector<size_t> missing_column_indices;
    const ProtobufSchemas::DescriptorHolder descriptor;
    std::unique_ptr<ProtobufSerializer> serializer;

    bool with_length_delimiter;
    bool flatten_google_wrappers;
};

class ProtobufSchemaReader : public IExternalSchemaReader
{
public:
    explicit ProtobufSchemaReader(const FormatSettings & format_settings);

    NamesAndTypesList readSchema() override;

private:
    const FormatSchemaInfo schema_info;
    bool skip_unsupported_fields;
    String google_protos_path;
};

/// proton: starts
/// Confluent framing + Protobuf binary datum encoding. Mainly used for Kafka.
/// Uses 3 caches:
/// 1. global: schema registry cache (base_url + credentials -> SchemaRegistry)
/// 2. SchemaRegistry: schema cache (schema_id -> schema)
/// 3. ProtobufConfluentRowInputFormat: deserializer cache (schema_id -> AvroDeserializer)
/// This is needed because KafkaStorage creates a new instance of InputFormat per a batch of messages
class ProtobufConfluentRowInputFormat final : public IRowInputFormat
{
public:
    ProtobufConfluentRowInputFormat(ReadBuffer & in_, const Block & header_, Params params_, const FormatSettings & format_settings_);
    String getName() const override { return "ProtobufConfluentRowInputFormat"; }

    // void setReadBuffer(ReadBuffer & buf) override;
    class SchemaRegistryWithCache;

private:
    bool readRow(MutableColumns & columns, RowReadExtension & row_read_extension) override;

    bool flatten_google_wrappers {false};
    bool collapse_map_entry {true};
    std::shared_ptr<SchemaRegistryWithCache> registry;
    /// Set when consume_schema_strategy is 'single': the subject whose registered schema versions
    /// the stream consumes, the id of its latest version (fast path), and the message the stream
    /// consumes. Messages of another subject, and messages resolving to another top-level message
    /// of an accepted schema, are skipped.
    String target_subject;
    std::optional<UInt32> target_schema_id;
    std::optional<String> target_message_full_name;
    std::vector<size_t> missing_column_indices;
};

class ProtobufConfluentSchemaReader : public IExternalSchemaReader
{
public:
    explicit ProtobufConfluentSchemaReader(const FormatSettings & format_settings);

    NamesAndTypesList readSchema() override;

private:
    std::shared_ptr<ProtobufConfluentRowInputFormat::SchemaRegistryWithCache> registry;
    String subject;
    /// Which top-level message to infer the columns from; empty means the schema's first message.
    String message_name;
    bool skip_unsupported_fields;
    bool collapse_map_entry {true};
};

class ProtobufSchemaWriter : public IExternalSchemaWriter
{
public:
    explicit ProtobufSchemaWriter(std::string_view schema_body_, const FormatSettings & settings_);

    void validate() override;
    bool write(bool replace_if_exist) override;

private:
    FormatSchemaInfo schema_info;
};

/// Decode a Confluent-wire-format protobuf message (schema ID + message indexes already read)
/// and return the JSON string representation of the decoded data.
/// Used by RawConfluentRowInputFormat for consume_schema_strategy is RAW.
String protobufConfluentToJson(
    const FormatSettings & format_settings, uint32_t schema_id, const std::vector<int64_t> & indexes, std::string_view payload);

/// proton: ends

}

#endif
