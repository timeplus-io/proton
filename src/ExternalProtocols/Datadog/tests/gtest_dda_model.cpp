#include <ExternalProtocols/Datadog/DDAModel.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <gtest/gtest.h>
#include <Poco/JSON/Array.h>
#include <Poco/JSON/Object.h>
#include "DataTypes/DataTypeString.h"

using namespace DB;
using namespace DDA;

class DDAModelTest : public ::testing::Test
{
protected:
    void SetUp() override { }
    void TearDown() override { }
};

TEST_F(DDAModelTest, ReadEnumTest)
{
    String data = "\x03";
    ReadBufferFromString rb(data);
    auto version = readEnum<MessageVersion>(rb);
    EXPECT_EQ(version, MessageVersion::V3);
}

TEST_F(DDAModelTest, ReadHeaderV1Test)
{
    const String data("\x01\x00\x0C\x05", 4);
    ReadBufferFromString rb(data);
    const auto header = readHeader(rb);

    EXPECT_EQ(header->Version, MessageVersion::V1);
    EXPECT_EQ(header->Encoding, MessageEncoding::Protobuf);
    EXPECT_EQ(header->Type, MessageType::CollectorProc);
    EXPECT_EQ(header->SubscriptionID, 5);
    EXPECT_EQ(header->OrgID, 0);
    EXPECT_EQ(header->Timestamp, 0);
}

std::string string_to_hex(const std::string & in)
{
    std::ostringstream oss;

    // Set output to hexadecimal, uppercase, with zero padding
    oss << std::hex << std::uppercase << std::setfill('0');

    // Convert each character
    for (unsigned char c : in)
    {
        oss << std::setw(2) << static_cast<int>(c);
    }

    return oss.str();
}

TEST_F(DDAModelTest, ReadHeaderV3Test)
{
    String data("\x03\x02\x17\x01\x64\x00\x00\x00\xE8\x03\x00\x00\x00\x00\x00\x00", sizeof(DDA::MessageHeader));
    ReadBufferFromString rb(data);
    const auto header = readHeader(rb);

    EXPECT_EQ(header->Version, MessageVersion::V3);
    EXPECT_EQ(header->Encoding, MessageEncoding::ZstdPB);
    EXPECT_EQ(header->Type, MessageType::ResCollector);
    EXPECT_EQ(header->SubscriptionID, 1);
    EXPECT_EQ(header->OrgID, 100);
    EXPECT_EQ(header->Timestamp, 1000);
}

TEST_F(DDAModelTest, WriteHeaderV3Test)
{
    MessageHeader header;
    header.Version = MessageVersion::V3;
    header.Encoding = MessageEncoding::Protobuf;
    header.Type = MessageType::ResCollector;
    header.SubscriptionID = 1;
    header.OrgID = 100;
    header.Timestamp = 1000;

    String result;
    WriteBufferFromString wb(result);
    writeHeaderV3(header, wb);
    wb.finalize();

    EXPECT_EQ(result.size(), 16);
    EXPECT_EQ(static_cast<uint8_t>(result[0]), 3);
    EXPECT_EQ(static_cast<uint8_t>(result[1]), 0);
    EXPECT_EQ(static_cast<uint8_t>(result[2]), 23);
}

TEST_F(DDAModelTest, GetLogTest)
{
    Poco::JSON::Array::Ptr arr(new Poco::JSON::Array());
    Poco::JSON::Object::Ptr log_obj(new Poco::JSON::Object());

    log_obj->set("message", "test message");
    log_obj->set("status", "info");
    log_obj->set("timestamp", 1234567890);
    log_obj->set("hostname", "test-host");
    log_obj->set("service", "test-service");
    log_obj->set("ddsource", "host");
    log_obj->set("ddtags", "env:test");

    arr->add(log_obj);

    Block blk_header;
    std::vector<int> column_positions(7, -1);
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "message"));
        column_positions[0] = 0;
    }
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "status"));
        column_positions[1] = 1;
    }
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "ddtags"));
        column_positions[6] = 2;
    }

    Block block = getLog(arr, blk_header, column_positions);

    EXPECT_EQ(block.rows(), 1);
    EXPECT_EQ(block.columns(), 3);
    EXPECT_EQ(block.getByPosition(0).name, "message");
    EXPECT_EQ(block.getByPosition(1).name, "status");
    EXPECT_EQ(block.getByPosition(2).name, "ddtags");
}

TEST_F(DDAModelTest, DecodeLogTest)
{
    String json_data
        = R"([{"message":"test","status":"info","timestamp":1234567890,"hostname":"host","service":"svc", "ddsource": "host", "ddtags":"env:test"}])";
    ReadBufferFromString rb(json_data);

    Block blk_header;
    std::vector<int> column_positions(7, -1);
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "message"));
        column_positions[0] = 0;
    }
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "status"));
        column_positions[1] = 1;
    }
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "ddtags"));
        column_positions[6] = 2;
    }

    Block block = decodeLog(rb, blk_header, column_positions);

    EXPECT_EQ(block.rows(), 1);
    EXPECT_EQ(block.columns(), 3);
}

TEST_F(DDAModelTest, PrepareBlockUnsupportedTypeTest)
{
    PODArray<char> data;
    Block block = prepareBlock(MessageType::CollectorConnections, std::move(data), {}, {});
    EXPECT_EQ(block.rows(), 0);
}

TEST_F(DDAModelTest, DecodeMetricTest)
{
    // Create a minimal MetricPayload protobuf
    datadog::agentpayload::MetricPayload payload;
    auto * series = payload.add_series();
    series->set_metric("test.metric");
    series->add_tags("env:test");
    series->set_type(datadog::agentpayload::MetricPayload_MetricType_GAUGE);
    series->set_unit("bytes");
    series->set_source_type_name("test_source");
    series->set_interval(60);

    auto * point = series->add_points();
    point->set_value(123.45);
    point->set_timestamp(1234567890);

    String serialized = payload.SerializeAsString();
    ReadBufferFromString rb(serialized);

    Block blk_header;
    std::vector<int> column_positions(13, -1);
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "metric"));
        column_positions[2] = 0;
    }
    {
        auto type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "tags"));
        column_positions[3] = 1;
    }
    {
        auto type = std::make_shared<DataTypeFloat64>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "points.value"));
        column_positions[4] = 2;
    }
    Block block = decodeMetric(rb, blk_header, column_positions);

    EXPECT_EQ(block.rows(), 1);
    EXPECT_EQ(block.columns(), 3);
    EXPECT_EQ(block.getByPosition(0).name, "metric");
    EXPECT_EQ(block.getByPosition(1).name, "tags");
    EXPECT_EQ(block.getByPosition(2).name, "points.value");
}

TEST_F(DDAModelTest, DecodeMetricEmptyTest)
{
    String empty_data = "invalid_protobuf";
    ReadBufferFromString rb(empty_data);

    Block header;
    std::vector<int> column_positions;
    Block block = decodeMetric(rb, header, column_positions);
    EXPECT_EQ(block.rows(), 0);
}

TEST_F(DDAModelTest, DecodeProcMsgTest)
{
    // Create header + protobuf data
    MessageHeader header;
    header.Version = MessageVersion::V3;
    header.Encoding = MessageEncoding::Protobuf;
    header.Type = MessageType::CollectorProc;
    header.SubscriptionID = 1;
    header.OrgID = 100;
    header.Timestamp = 1000;

    // Create CollectorProc protobuf
    datadog::process_agent::CollectorProc proc;
    proc.set_hostname("test-host");
    proc.set_groupid(123);

    auto * process = proc.add_processes();
    process->set_pid(456);
    process->set_createtime(1234567890);
    auto * command = process->mutable_command();
    command->add_args("timeplusd");
    command->add_args("server");

    String proc_data = proc.SerializeAsString();

    // Combine header + data
    String combined_data;
    WriteBufferFromString wb(combined_data);
    writeHeaderV3(header, wb);
    wb.write(proc_data.data(), proc_data.size());
    wb.finalize();

    ReadBufferFromString rb(combined_data);

    Block blk_header;
    std::vector<int> column_positions(143, -1);
    {
        auto type = std::make_shared<DataTypeString>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "hostname"));
        column_positions[0] = 0;
    }
    {
        auto type = std::make_shared<DataTypeInt32>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "processes.pid"));
        column_positions[2] = 1;
    }
    {
        auto type = std::make_shared<DataTypeArray>(std::make_shared<DataTypeString>());
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "processes.command.args"));
        column_positions[11] = 2;
    }
    {
        auto type = std::make_shared<DataTypeInt32>();
        auto col = type->createColumn();
        blk_header.insert(ColumnWithTypeAndName(std::move(col), type, "hint_mask"));
        column_positions[142] = 3;
    }

    auto result = decodeProcMsg(rb, blk_header, column_positions);

    EXPECT_NE(result.first, nullptr);
    EXPECT_EQ(result.first->Type, MessageType::CollectorProc);
    EXPECT_EQ(result.second.rows(), 1);
    EXPECT_EQ(result.second.columns(), 4);
}

TEST_F(DDAModelTest, DecodeProcMsgInvalidHeaderTest)
{
    String invalid_data = "\x04\x00\x17\x01";
    ReadBufferFromString rb(invalid_data);

    Block blk_header;
    std::vector<int> column_positions;

    EXPECT_THROW(decodeProcMsg(rb, blk_header, column_positions), std::runtime_error);
}
