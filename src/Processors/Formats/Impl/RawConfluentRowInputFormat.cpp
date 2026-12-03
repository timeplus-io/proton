#include <Processors/Formats/Impl/RawConfluentRowInputFormat.h>

#include <Columns/ColumnString.h>
#include <Formats/KafkaSchemaRegistry.h>
#include <IO/ReadBuffer.h>

#if USE_AVRO
#include <Formats/KafkaSchemaRegistryForAvro.h>
#include <Encoder.hh>
#include <Generic.hh>
#include <GenericDatum.hh>
#include <Stream.hh>
#include <ValidSchema.hh>
#endif

#if USE_PROTOBUF
#include <Processors/Formats/Impl/ProtobufRowInputFormat.h>
#include <IO/VarInt.h>
#endif

namespace DB
{

namespace ErrorCodes
{
extern const int INVALID_DATA;
extern const int LOGICAL_ERROR;
}

RawConfluentRowInputFormat::RawConfluentRowInputFormat(
    const Block & header_, ReadBuffer & in_, Params params_, const FormatSettings & format_settings_, const String & format_name_)
    : IRowInputFormat(header_, in_, params_, ProcessorID::AvroConfluentRowInputFormatID)
    , format_settings(format_settings_)
    , format_name(format_name_)
{
}

void RawConfluentRowInputFormat::resetParser()
{
    IRowInputFormat::resetParser();
}

void RawConfluentRowInputFormat::setReadBuffer(ReadBuffer & buf)
{
    IRowInputFormat::setReadBuffer(buf);
}

bool RawConfluentRowInputFormat::readRow(MutableColumns & columns, RowReadExtension &)
{
    if (in->eof())
        return false;

    /// Skip tombstone records (kafka messages with null value)
    if (in->available() == 0)
        return false;

    if (format_name == "Avro")
        return readAvroRow(columns);
    else if (format_name == "ProtobufSingle")
        return readProtobufRow(columns);

    throw Exception(
        ErrorCodes::LOGICAL_ERROR,
        "RawConfluentRowInputFormat does not support format '{}'",
        format_name);
}

bool RawConfluentRowInputFormat::readAvroRow(MutableColumns & columns)
{
#if USE_AVRO
    /// Read the 5-byte Confluent header (magic byte + 4-byte schema ID)
    auto schema_id = KafkaSchemaRegistry::readSchemaId(*in);

    /// Read the remaining raw bytes of this message
    auto remaining = static_cast<size_t>(in->available());
    if (remaining == 0)
    {
        assert_cast<ColumnString &>(*columns[0]).insertDefault();
        return true;
    }

    /// Copy the remaining bytes into a contiguous buffer for the Avro decoder
    String payload(in->position(), remaining);
    in->position() += remaining;

    /// Fetch the Avro schema from the registry
    auto schema_registry = KafkaSchemaRegistryForAvro::getOrCreate(format_settings);
    auto schema = schema_registry->getSchema(schema_id);

    /// Decode the binary data into a GenericDatum
    auto input_stream = avro::memoryInputStream(
        reinterpret_cast<const uint8_t *>(payload.data()), payload.size());
    auto decoder = avro::binaryDecoder();
    decoder->init(*input_stream);
    avro::GenericDatum datum(schema);
    avro::GenericReader::read(*decoder, datum);

    /// Encode the GenericDatum as JSON into a string
    std::ostringstream json_stream;
    auto output_stream = avro::ostreamOutputStream(json_stream);
    auto json_encoder = avro::jsonEncoder(schema);
    json_encoder->init(*output_stream);
    avro::GenericWriter::write(*json_encoder, datum);
    json_encoder->flush();

    assert_cast<ColumnString &>(*columns[0]).insertData(json_stream.str().data(), json_stream.str().size());
    return true;
#else
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Avro support is not enabled");
#endif
}

bool RawConfluentRowInputFormat::readProtobufRow(MutableColumns & columns)
{
#if USE_PROTOBUF
    /// Read the 5-byte Confluent header (magic byte + 4-byte schema ID)
    auto schema_id = KafkaSchemaRegistry::readSchemaId(*in);

    /// Read the protobuf message indexes (varint count + indexes)
    Int64 indexes_count = 0;
    readVarInt(indexes_count, *in);

    static constexpr Int64 MAX_INDEXES_COUNT = 128;
    if (indexes_count < 0 || indexes_count > MAX_INDEXES_COUNT)
        throw Exception(
            ErrorCodes::INVALID_DATA,
            "Confluent protobuf message index count {} is out of valid range [0, {}]",
            indexes_count,
            MAX_INDEXES_COUNT);

    std::vector<Int64> indexes;
    indexes.reserve(indexes_count < 1 ? 1 : indexes_count);

    if (indexes_count < 1)
    {
        indexes.push_back(0);
    }
    else
    {
        for (Int64 i = 0; i < indexes_count; i++)
        {
            Int64 ind = 0;
            readVarInt(ind, *in);
            indexes.push_back(ind);
        }
    }

    /// Read the remaining binary payload
    auto remaining = static_cast<size_t>(in->available());
    String payload;
    if (remaining > 0)
    {
        payload.assign(in->position(), remaining);
        in->position() += remaining;
    }

    /// Decode and convert to JSON using the shared helper
    String json_output = protobufConfluentToJson(format_settings, schema_id, indexes, payload);
    assert_cast<ColumnString &>(*columns[0]).insertData(json_output.data(), json_output.size());
    return true;
#else
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Protobuf support is not enabled");
#endif
}

void RawConfluentRowInputFormat::syncAfterError()
{
    /// Skip until the end of the current kafka message
    in->tryIgnore(in->available());
}

}
