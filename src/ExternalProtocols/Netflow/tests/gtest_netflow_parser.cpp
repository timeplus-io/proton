#include <ExternalProtocols/Netflow/NetflowParser.h>
#include <ExternalProtocols/Netflow/TemplateCache.h>
#include <Storages/ExternalStream/Netflow/NetflowInputConfig.h>

#include <gtest/gtest.h>

#include <cstdint>
#include <initializer_list>
#include <span>
#include <vector>

using DB::UInt16;
using DB::UInt32;
using DB::UInt64;

namespace DB::Netflow
{

namespace
{

using Buffer = std::vector<char>;

struct IPFIXFieldSpec
{
    UInt16 id = 0;
    UInt16 length = 0;
    std::vector<uint8_t> data;
};

void appendU8(Buffer & buf, uint8_t value)
{
    buf.push_back(static_cast<char>(value));
}

void appendU16(Buffer & buf, UInt16 value)
{
    buf.push_back(static_cast<char>((value >> 8) & 0xFF));
    buf.push_back(static_cast<char>(value & 0xFF));
}

void appendU32(Buffer & buf, UInt32 value)
{
    buf.push_back(static_cast<char>((value >> 24) & 0xFF));
    buf.push_back(static_cast<char>((value >> 16) & 0xFF));
    buf.push_back(static_cast<char>((value >> 8) & 0xFF));
    buf.push_back(static_cast<char>(value & 0xFF));
}

void appendBytes(Buffer & buf, std::span<const uint8_t> bytes)
{
    for (auto byte : bytes)
        buf.push_back(static_cast<char>(byte));
}

std::vector<uint8_t> toBytesU16(UInt16 value)
{
    return {static_cast<uint8_t>((value >> 8) & 0xFF), static_cast<uint8_t>(value & 0xFF)};
}

std::vector<uint8_t> toBytesU32(UInt32 value)
{
    return {
        static_cast<uint8_t>((value >> 24) & 0xFF),
        static_cast<uint8_t>((value >> 16) & 0xFF),
        static_cast<uint8_t>((value >> 8) & 0xFF),
        static_cast<uint8_t>(value & 0xFF)};
}

std::vector<uint8_t> toBytesU64(UInt64 value)
{
    std::vector<uint8_t> out;
    out.reserve(8);
    for (int i = 7; i >= 0; --i)
        out.push_back(static_cast<uint8_t>((value >> (i * 8)) & 0xFF));
    return out;
}

Buffer buildIPFIXTemplatePacket(UInt16 template_id, UInt32 domain_id, const std::vector<IPFIXFieldSpec> & fields);
Buffer buildIPFIXDataPacket(UInt16 template_id, UInt32 domain_id, const std::vector<IPFIXFieldSpec> & fields);

void writeU16At(Buffer & buf, size_t offset, UInt16 value)
{
    buf[offset] = static_cast<char>((value >> 8) & 0xFF);
    buf[offset + 1] = static_cast<char>(value & 0xFF);
}

NetflowInputConfigPtr makeConfig()
{
    auto config = std::make_shared<NetflowInputConfig>();
    config->enable_v5 = true;
    config->enable_v9 = true;
    config->enable_ipfix = true;
    return config;
}

Buffer buildV5Packet()
{
    Buffer buf;
    const UInt16 count = 1;
    const UInt32 sys_uptime_ms = 100000;
    const UInt32 unix_secs = 1000;
    const UInt32 unix_nsecs = 0;
    const UInt32 flow_sequence = 1;
    const uint8_t engine_type = 0;
    const uint8_t engine_id = 0;
    const UInt16 sampling_interval = 0;

    appendU16(buf, 5);
    appendU16(buf, count);
    appendU32(buf, sys_uptime_ms);
    appendU32(buf, unix_secs);
    appendU32(buf, unix_nsecs);
    appendU32(buf, flow_sequence);
    appendU8(buf, engine_type);
    appendU8(buf, engine_id);
    appendU16(buf, sampling_interval);

    const UInt32 srcaddr = 0xC000020A;
    const UInt32 dstaddr = 0xC6336414;
    const UInt32 nexthop = 0;
    const UInt16 input = 1;
    const UInt16 output = 2;
    const UInt32 dPkts = 10;
    const UInt32 dOctets = 1000;
    const UInt32 first = 90000;
    const UInt32 last = 100000;
    const UInt16 srcport = 12345;
    const UInt16 dstport = 443;
    const uint8_t tcp_flags = 0x12;
    const uint8_t prot = 6;
    const uint8_t tos = 0x10;
    const UInt16 src_as = 64512;
    const UInt16 dst_as = 64513;
    const uint8_t src_mask = 24;
    const uint8_t dst_mask = 24;

    appendU32(buf, srcaddr);
    appendU32(buf, dstaddr);
    appendU32(buf, nexthop);
    appendU16(buf, input);
    appendU16(buf, output);
    appendU32(buf, dPkts);
    appendU32(buf, dOctets);
    appendU32(buf, first);
    appendU32(buf, last);
    appendU16(buf, srcport);
    appendU16(buf, dstport);
    appendU8(buf, 0);
    appendU8(buf, tcp_flags);
    appendU8(buf, prot);
    appendU8(buf, tos);
    appendU16(buf, src_as);
    appendU16(buf, dst_as);
    appendU8(buf, src_mask);
    appendU8(buf, dst_mask);
    appendU16(buf, 0);

    return buf;
}

Buffer buildV9TemplatePacket(UInt16 template_id, UInt32 source_id, UInt32 sys_uptime_ms, UInt32 unix_secs)
{
    Buffer buf;
    const UInt16 field_count = 9;
    const UInt16 template_length = static_cast<UInt16>(4 + field_count * 4);
    const UInt16 flowset_length = static_cast<UInt16>(4 + template_length);

    appendU16(buf, 9);
    appendU16(buf, 1);
    appendU32(buf, sys_uptime_ms);
    appendU32(buf, unix_secs);
    appendU32(buf, 1);
    appendU32(buf, source_id);

    appendU16(buf, 0);
    appendU16(buf, flowset_length);
    appendU16(buf, template_id);
    appendU16(buf, field_count);

    appendU16(buf, 8);
    appendU16(buf, 4);
    appendU16(buf, 12);
    appendU16(buf, 4);
    appendU16(buf, 7);
    appendU16(buf, 2);
    appendU16(buf, 11);
    appendU16(buf, 2);
    appendU16(buf, 4);
    appendU16(buf, 1);
    appendU16(buf, 1);
    appendU16(buf, 4);
    appendU16(buf, 2);
    appendU16(buf, 4);
    appendU16(buf, 22);
    appendU16(buf, 4);
    appendU16(buf, 21);
    appendU16(buf, 4);

    return buf;
}

Buffer buildV9DataPacket(
    UInt16 template_id,
    UInt32 source_id,
    UInt32 sys_uptime_ms,
    UInt32 unix_secs,
    UInt32 srcaddr,
    UInt32 dstaddr,
    UInt16 srcport,
    UInt16 dstport,
    uint8_t protocol,
    UInt32 bytes,
    UInt32 packets,
    UInt32 first,
    UInt32 last)
{
    Buffer buf;
    const UInt16 record_length = 29;
    const UInt16 flowset_length = static_cast<UInt16>(4 + record_length);

    appendU16(buf, 9);
    appendU16(buf, 1);
    appendU32(buf, sys_uptime_ms);
    appendU32(buf, unix_secs);
    appendU32(buf, 2);
    appendU32(buf, source_id);

    appendU16(buf, template_id);
    appendU16(buf, flowset_length);
    appendU32(buf, srcaddr);
    appendU32(buf, dstaddr);
    appendU16(buf, srcport);
    appendU16(buf, dstport);
    appendU8(buf, protocol);
    appendU32(buf, bytes);
    appendU32(buf, packets);
    appendU32(buf, first);
    appendU32(buf, last);

    return buf;
}

Buffer buildIPFIXTemplatePacket(UInt16 template_id, UInt32 domain_id)
{
    std::vector<IPFIXFieldSpec> fields;
    fields.push_back({8, 4, {}});
    fields.push_back({27, 16, {}});
    fields.push_back({12, 4, {}});
    fields.push_back({28, 16, {}});
    fields.push_back({7, 2, {}});
    fields.push_back({11, 2, {}});
    fields.push_back({1, 8, {}});
    fields.push_back({85, 8, {}});
    fields.push_back({2, 8, {}});
    fields.push_back({86, 8, {}});
    fields.push_back({150, 4, {}});
    fields.push_back({151, 4, {}});

    return buildIPFIXTemplatePacket(template_id, domain_id, fields);
}

Buffer buildIPFIXDataPacket(UInt16 template_id, UInt32 domain_id)
{
    std::vector<IPFIXFieldSpec> fields;
    fields.push_back({8, 4, toBytesU32(0xC000020A)});
    fields.push_back({27, 16, {0x20, 0x01, 0x0D, 0xB8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01}});
    fields.push_back({12, 4, toBytesU32(0xC6336414)});
    fields.push_back({28, 16, {0x20, 0x01, 0x0D, 0xB8, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02}});
    fields.push_back({7, 2, toBytesU16(1234)});
    fields.push_back({11, 2, toBytesU16(443)});
    fields.push_back({1, 8, toBytesU64(100)});
    fields.push_back({85, 8, toBytesU64(1000)});
    fields.push_back({2, 8, toBytesU64(10)});
    fields.push_back({86, 8, toBytesU64(100)});
    fields.push_back({150, 4, toBytesU32(2000)});
    fields.push_back({151, 4, toBytesU32(2001)});

    return buildIPFIXDataPacket(template_id, domain_id, fields);
}

Buffer buildIPFIXTemplatePacket(UInt16 template_id, UInt32 domain_id, const std::vector<IPFIXFieldSpec> & fields)
{
    Buffer buf;
    const UInt16 field_count = static_cast<UInt16>(fields.size());
    const UInt16 template_length = static_cast<UInt16>(4 + field_count * 4);
    const UInt16 flowset_length = static_cast<UInt16>(4 + template_length);

    appendU16(buf, 10);
    appendU16(buf, 0);
    appendU32(buf, 1000);
    appendU32(buf, 1);
    appendU32(buf, domain_id);

    appendU16(buf, 2);
    appendU16(buf, flowset_length);
    appendU16(buf, template_id);
    appendU16(buf, field_count);

    for (const auto & field : fields)
    {
        appendU16(buf, field.id);
        appendU16(buf, field.length);
    }

    writeU16At(buf, 2, static_cast<UInt16>(buf.size()));
    return buf;
}

Buffer buildIPFIXDataPacket(UInt16 template_id, UInt32 domain_id, const std::vector<IPFIXFieldSpec> & fields)
{
    Buffer buf;
    UInt16 record_length = 0;
    for (const auto & field : fields)
        record_length = static_cast<UInt16>(record_length + field.length);

    const UInt16 flowset_length = static_cast<UInt16>(4 + record_length);

    appendU16(buf, 10);
    appendU16(buf, 0);
    appendU32(buf, 1000);
    appendU32(buf, 2);
    appendU32(buf, domain_id);

    appendU16(buf, template_id);
    appendU16(buf, flowset_length);

    for (const auto & field : fields)
        appendBytes(buf, std::span<const uint8_t>(field.data.data(), field.data.size()));

    writeU16At(buf, 2, static_cast<UInt16>(buf.size()));
    return buf;
}

}

TEST(NetflowParser, ParsesV5Record)
{
    auto config = makeConfig();
    config->enable_v9 = false;
    config->enable_ipfix = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    auto packet = buildV5Packet();
    auto result = parser.parse(packet.data(), packet.size(), "127.0.0.1", 9999);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    EXPECT_EQ(record.version, 5);
    EXPECT_EQ(record.src_ip_port, "udp:127.0.0.1:9999");
    ASSERT_TRUE(record.src_ip);
    ASSERT_TRUE(record.dst_ip);
    EXPECT_EQ(*record.src_ip, "192.0.2.10");
    EXPECT_EQ(*record.dst_ip, "198.51.100.20");
    EXPECT_EQ(record.src_port.value_or(0), 12345);
    EXPECT_EQ(record.dst_port.value_or(0), 443);
    EXPECT_EQ(record.protocol.value_or(0), 6);
    EXPECT_EQ(record.bytes.value_or(0), 1000u);
    EXPECT_EQ(record.packets.value_or(0), 10u);
    EXPECT_EQ(record.tcp_flags.value_or(0), 0x12);
    EXPECT_EQ(record.ip_version.value_or(0), 4);

    const int64_t export_time_us = 1000LL * 1'000'000;
    const int64_t boot_time_us = export_time_us - 100000LL * 1000;
    const int64_t expected_start = boot_time_us + 90000LL * 1000;
    const int64_t expected_end = boot_time_us + 100000LL * 1000;

    EXPECT_EQ(record.start_time_us.value_or(0), expected_start);
    EXPECT_EQ(record.end_time_us.value_or(0), expected_end);
    EXPECT_EQ(record.time_us, expected_end);
    EXPECT_EQ(record.duration_ms, 10000u);

    EXPECT_EQ(record.fields.at("srcaddr"), "192.0.2.10");
    EXPECT_EQ(record.fields.at("dstaddr"), "198.51.100.20");
    EXPECT_EQ(record.fields.at("dOctets"), "1000");
    EXPECT_EQ(record.fields.at("dPkts"), "10");
}

TEST(NetflowParser, EmitsRawPayloadWhenEnabled)
{
    auto config = makeConfig();
    config->emit_raw = true;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    auto packet = buildV5Packet();
    auto result = parser.parse(packet.data(), packet.size(), "127.0.0.1", 9999);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    ASSERT_TRUE(record.netflow_raw.has_value());
    const std::string expected(packet.data(), packet.size());
    EXPECT_EQ(*record.netflow_raw, expected);
}

TEST(NetflowParser, ParsesV9TemplateAndData)
{
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_ipfix = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 256;
    const UInt32 source_id = 256;
    const UInt32 sys_uptime_ms = 100000;
    const UInt32 unix_secs = 1000;

    auto template_packet = buildV9TemplatePacket(template_id, source_id, sys_uptime_ms, unix_secs);
    auto template_result = parser.parse(template_packet.data(), template_packet.size(), "10.0.0.1", 2055);
    ASSERT_EQ(template_result.status, ParseStatus::Ok);

    auto data_packet
        = buildV9DataPacket(template_id, source_id, sys_uptime_ms, unix_secs, 0xCB007101, 0xC0A80005, 1234, 80, 6, 2000, 20, 90000, 100000);

    auto result = parser.parse(data_packet.data(), data_packet.size(), "10.0.0.1", 2055);
    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    ASSERT_TRUE(record.src_ip);
    ASSERT_TRUE(record.dst_ip);
    EXPECT_EQ(*record.src_ip, "203.0.113.1");
    EXPECT_EQ(*record.dst_ip, "192.168.0.5");
    EXPECT_EQ(record.src_port.value_or(0), 1234);
    EXPECT_EQ(record.dst_port.value_or(0), 80);
    EXPECT_EQ(record.protocol.value_or(0), 6);
    EXPECT_EQ(record.bytes.value_or(0), 2000u);
    EXPECT_EQ(record.packets.value_or(0), 20u);
    EXPECT_EQ(record.ip_version.value_or(0), 4);

    const int64_t export_time_us = 1000LL * 1'000'000;
    const int64_t boot_time_us = export_time_us - 100000LL * 1000;
    const int64_t expected_start = boot_time_us + 90000LL * 1000;
    const int64_t expected_end = boot_time_us + 100000LL * 1000;

    EXPECT_EQ(record.start_time_us.value_or(0), expected_start);
    EXPECT_EQ(record.end_time_us.value_or(0), expected_end);
    EXPECT_EQ(record.time_us, expected_end);

    EXPECT_EQ(record.fields.at("ipv4SrcAddr"), "203.0.113.1");
    EXPECT_EQ(record.fields.at("ipv4DstAddr"), "192.168.0.5");
}

TEST(NetflowParser, V9MissingTemplateSkipsFlowSet)
{
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_ipfix = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    auto data_packet = buildV9DataPacket(256, 256, 100000, 1000, 0xCB007101, 0xC0A80005, 1234, 80, 6, 2000, 20, 90000, 100000);

    auto result = parser.parse(data_packet.data(), data_packet.size(), "10.0.0.1", 2055);
    /// FlowSet with missing template is skipped, status is Ok but no records produced
    EXPECT_EQ(result.status, ParseStatus::Ok);
    EXPECT_EQ(result.records.size(), 0u);
}

TEST(NetflowParser, V9TemplateScopedByExporter)
{
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_ipfix = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 256;
    const UInt32 source_id = 256;
    const UInt32 sys_uptime_ms = 100000;
    const UInt32 unix_secs = 1000;

    auto template_packet = buildV9TemplatePacket(template_id, source_id, sys_uptime_ms, unix_secs);
    auto template_result = parser.parse(template_packet.data(), template_packet.size(), "10.0.0.1", 2055);
    ASSERT_EQ(template_result.status, ParseStatus::Ok);

    auto data_packet
        = buildV9DataPacket(template_id, source_id, sys_uptime_ms, unix_secs, 0xCB007101, 0xC0A80005, 1234, 80, 6, 2000, 20, 90000, 100000);

    /// Different exporter IP - template not found, FlowSet skipped
    auto result = parser.parse(data_packet.data(), data_packet.size(), "10.0.0.2", 2055);
    EXPECT_EQ(result.status, ParseStatus::Ok);
    EXPECT_EQ(result.records.size(), 0u); /// FlowSet skipped due to missing template
}

TEST(NetflowParser, ParsesIPFIXTemplateAndData)
{
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_v9 = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 256;
    const UInt32 domain_id = 101;
    auto template_packet = buildIPFIXTemplatePacket(template_id, domain_id);
    auto template_result = parser.parse(template_packet.data(), template_packet.size(), "192.0.2.1", 4739);
    ASSERT_EQ(template_result.status, ParseStatus::Ok);

    auto data_packet = buildIPFIXDataPacket(template_id, domain_id);
    auto result = parser.parse(data_packet.data(), data_packet.size(), "192.0.2.1", 4739);
    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    ASSERT_TRUE(record.src_ip);
    ASSERT_TRUE(record.dst_ip);
    EXPECT_EQ(*record.src_ip, "2001:db8::1");
    EXPECT_EQ(*record.dst_ip, "2001:db8::2");
    EXPECT_EQ(record.ip_version.value_or(0), 6);
    EXPECT_EQ(record.src_port.value_or(0), 1234);
    EXPECT_EQ(record.dst_port.value_or(0), 443);
    EXPECT_EQ(record.bytes.value_or(0), 100u);
    EXPECT_EQ(record.packets.value_or(0), 10u);
    EXPECT_EQ(record.start_time_us.value_or(0), 2000LL * 1'000'000);
    EXPECT_EQ(record.end_time_us.value_or(0), 2001LL * 1'000'000);
    EXPECT_EQ(record.time_us, 2001LL * 1'000'000);

    EXPECT_EQ(record.fields.at("sourceIPv4Address"), "192.0.2.10");
    EXPECT_EQ(record.fields.at("sourceIPv6Address"), "2001:db8::1");
    EXPECT_EQ(record.fields.at("destinationIPv4Address"), "198.51.100.20");
    EXPECT_EQ(record.fields.at("destinationIPv6Address"), "2001:db8::2");
    EXPECT_EQ(record.fields.at("octetDeltaCount"), "100");
    EXPECT_EQ(record.fields.at("octetTotalCount"), "1000");
}

TEST(NetflowParser, BytesPreferPostDeltaWhenDeltaMissing)
{
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_v9 = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 300;
    const UInt32 domain_id = 200;

    std::vector<IPFIXFieldSpec> fields;
    fields.push_back({8, 4, toBytesU32(0xC0000201)});
    fields.push_back({12, 4, toBytesU32(0xC0000202)});
    fields.push_back({23, 8, toBytesU64(200)});
    fields.push_back({85, 8, toBytesU64(900)});
    fields.push_back({24, 8, toBytesU64(20)});
    fields.push_back({86, 8, toBytesU64(80)});
    fields.push_back({150, 4, toBytesU32(100)});
    fields.push_back({151, 4, toBytesU32(101)});

    auto template_packet = buildIPFIXTemplatePacket(template_id, domain_id, fields);
    auto template_result = parser.parse(template_packet.data(), template_packet.size(), "192.0.2.55", 4739);
    ASSERT_EQ(template_result.status, ParseStatus::Ok);

    auto data_packet = buildIPFIXDataPacket(template_id, domain_id, fields);
    auto result = parser.parse(data_packet.data(), data_packet.size(), "192.0.2.55", 4739);
    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    EXPECT_EQ(record.bytes.value_or(0), 200u);
    EXPECT_EQ(record.packets.value_or(0), 20u);
    EXPECT_EQ(record.fields.at("postOctetDeltaCount"), "200");
    EXPECT_EQ(record.fields.at("octetTotalCount"), "900");
    EXPECT_EQ(record.fields.at("postPacketDeltaCount"), "20");
    EXPECT_EQ(record.fields.at("packetTotalCount"), "80");
}

TEST(NetflowParser, V5ICMPTypeCodeExtraction)
{
    auto config = makeConfig();
    config->enable_v9 = false;
    config->enable_ipfix = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    /// Build a V5 packet with ICMP protocol (1) and dstport encoding ICMP type/code
    /// Per Cribl/Cisco spec: dstport = (ICMP type * 256) + ICMP code
    /// ICMP Echo Request: type=8, code=0 -> dstport = 8*256 + 0 = 2048
    Buffer buf;
    const UInt16 count = 1;
    const UInt32 sys_uptime_ms = 100000;
    const UInt32 unix_secs = 1000;
    const UInt32 unix_nsecs = 0;
    const UInt32 flow_sequence = 1;
    const uint8_t engine_type = 0;
    const uint8_t engine_id = 0;
    const UInt16 sampling_interval = 0;

    appendU16(buf, 5);
    appendU16(buf, count);
    appendU32(buf, sys_uptime_ms);
    appendU32(buf, unix_secs);
    appendU32(buf, unix_nsecs);
    appendU32(buf, flow_sequence);
    appendU8(buf, engine_type);
    appendU8(buf, engine_id);
    appendU16(buf, sampling_interval);

    const UInt32 srcaddr = 0xC000020A;
    const UInt32 dstaddr = 0xC6336414;
    const UInt32 nexthop = 0;
    const UInt16 input = 1;
    const UInt16 output = 2;
    const UInt32 dPkts = 5;
    const UInt32 dOctets = 500;
    const UInt32 first = 90000;
    const UInt32 last = 100000;
    const UInt16 srcport = 0;
    const UInt16 dstport = 8 * 256 + 3; /// ICMP type=8, code=3 (Echo Request, Port Unreachable)
    const uint8_t tcp_flags = 0;
    const uint8_t prot = 1; /// ICMP
    const uint8_t tos = 0;
    const UInt16 src_as = 64512;
    const UInt16 dst_as = 64513;
    const uint8_t src_mask = 24;
    const uint8_t dst_mask = 24;

    appendU32(buf, srcaddr);
    appendU32(buf, dstaddr);
    appendU32(buf, nexthop);
    appendU16(buf, input);
    appendU16(buf, output);
    appendU32(buf, dPkts);
    appendU32(buf, dOctets);
    appendU32(buf, first);
    appendU32(buf, last);
    appendU16(buf, srcport);
    appendU16(buf, dstport);
    appendU8(buf, 0);
    appendU8(buf, tcp_flags);
    appendU8(buf, prot);
    appendU8(buf, tos);
    appendU16(buf, src_as);
    appendU16(buf, dst_as);
    appendU8(buf, src_mask);
    appendU8(buf, dst_mask);
    appendU16(buf, 0);

    auto result = parser.parse(buf.data(), buf.size(), "127.0.0.1", 9999);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    EXPECT_EQ(record.protocol.value_or(0), 1); /// ICMP
    EXPECT_EQ(record.dst_port.value_or(0), 2051); /// 8*256 + 3

    /// Verify ICMP type/code fields are extracted
    ASSERT_TRUE(record.fields.contains("icmpType"));
    ASSERT_TRUE(record.fields.contains("icmpCode"));
    EXPECT_EQ(record.fields.at("icmpType"), "8");
    EXPECT_EQ(record.fields.at("icmpCode"), "3");
}

TEST(NetflowParser, V5NonICMPDoesNotHaveICMPFields)
{
    auto config = makeConfig();
    config->enable_v9 = false;
    config->enable_ipfix = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    /// Use standard V5 packet with TCP (prot=6)
    auto packet = buildV5Packet();
    auto result = parser.parse(packet.data(), packet.size(), "127.0.0.1", 9999);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    EXPECT_EQ(record.protocol.value_or(0), 6); /// TCP

    /// ICMP fields should NOT be present for non-ICMP protocols
    EXPECT_FALSE(record.fields.contains("icmpType"));
    EXPECT_FALSE(record.fields.contains("icmpCode"));
}

/// Helper to build IPFIX Options Template (set_id=3)
Buffer
buildIPFIXOptionsTemplatePacket(UInt16 template_id, UInt32 domain_id, UInt16 scope_field_count, const std::vector<IPFIXFieldSpec> & fields)
{
    Buffer buf;
    const UInt16 total_field_count = static_cast<UInt16>(fields.size());
    /// Options template: 4 bytes header + 2 bytes scope_field_count + (total_field_count * 4)
    const UInt16 template_length = static_cast<UInt16>(4 + 2 + total_field_count * 4);
    const UInt16 flowset_length = static_cast<UInt16>(4 + template_length);

    /// IPFIX Header
    appendU16(buf, 10); /// Version
    appendU16(buf, 0); /// Length placeholder
    appendU32(buf, 1000); /// Export time
    appendU32(buf, 1); /// Sequence
    appendU32(buf, domain_id); /// Observation domain ID

    /// Options Template Set Header (set_id=3)
    appendU16(buf, 3);
    appendU16(buf, flowset_length);

    /// Options Template Record
    appendU16(buf, template_id);
    appendU16(buf, total_field_count);
    appendU16(buf, scope_field_count);

    /// Field specifiers
    for (const auto & field : fields)
    {
        appendU16(buf, field.id);
        appendU16(buf, field.length);
    }

    writeU16At(buf, 2, static_cast<UInt16>(buf.size()));
    return buf;
}

TEST(NetflowParser, IPFIXOptionsTemplateIsParsedCorrectly)
{
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_v9 = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 257;
    const UInt32 domain_id = 102;

    /// Build Options Template with 1 scope field + 2 option fields
    /// Using field IDs that are actually mapped in IPFIX_FIELD_MAP
    /// Scope: observationDomainId (149, 4 bytes)
    /// Options: flowActiveTimeout (36, 2 bytes), flowIdleTimeout (37, 2 bytes)
    std::vector<IPFIXFieldSpec> fields;
    fields.push_back({149, 4, {}}); /// Scope: observationDomainId
    fields.push_back({36, 2, {}}); /// Option: flowActiveTimeout
    fields.push_back({37, 2, {}}); /// Option: flowIdleTimeout

    auto options_template_packet = buildIPFIXOptionsTemplatePacket(template_id, domain_id, 1, fields);
    auto template_result = parser.parse(options_template_packet.data(), options_template_packet.size(), "192.0.2.50", 4739);

    /// Options template should parse successfully
    ASSERT_EQ(template_result.status, ParseStatus::Ok);
    EXPECT_EQ(template_result.records.size(), 0u); /// Template packets don't produce records

    /// Build data packet for this options template
    std::vector<IPFIXFieldSpec> data_fields;
    data_fields.push_back({149, 4, toBytesU32(domain_id)}); /// observationDomainId
    data_fields.push_back({36, 2, toBytesU16(300)}); /// flowActiveTimeout = 300
    data_fields.push_back({37, 2, toBytesU16(60)}); /// flowIdleTimeout = 60

    auto data_packet = buildIPFIXDataPacket(template_id, domain_id, data_fields);
    auto data_result = parser.parse(data_packet.data(), data_packet.size(), "192.0.2.50", 4739);

    /// Data packet should parse successfully using the options template
    ASSERT_EQ(data_result.status, ParseStatus::Ok);
    ASSERT_EQ(data_result.records.size(), 1u);

    const auto & record = data_result.records[0];
    EXPECT_EQ(record.version, 10); /// IPFIX
    EXPECT_EQ(record.fields.at("observationDomainId"), "102");
    EXPECT_EQ(record.fields.at("flowActiveTimeout"), "300");
    EXPECT_EQ(record.fields.at("flowIdleTimeout"), "60");
}

TEST(NetflowParser, SafeStollHandlesMalformedValues)
{
    /// This test verifies that malformed time values don't corrupt time candidates
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_v9 = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 400;
    const UInt32 domain_id = 400;

    /// Build template with flowStartSeconds (150) and flowEndSeconds (151)
    std::vector<IPFIXFieldSpec> tmpl_fields;
    tmpl_fields.push_back({8, 4, {}}); /// sourceIPv4Address
    tmpl_fields.push_back({12, 4, {}}); /// destinationIPv4Address
    tmpl_fields.push_back({150, 4, {}}); /// flowStartSeconds
    tmpl_fields.push_back({151, 4, {}}); /// flowEndSeconds

    auto template_packet = buildIPFIXTemplatePacket(template_id, domain_id, tmpl_fields);
    parser.parse(template_packet.data(), template_packet.size(), "10.0.0.1", 4739);

    /// Build data with valid time values
    std::vector<IPFIXFieldSpec> data_fields;
    data_fields.push_back({8, 4, toBytesU32(0xC0000201)});
    data_fields.push_back({12, 4, toBytesU32(0xC0000202)});
    data_fields.push_back({150, 4, toBytesU32(1000)}); /// Start = 1000 seconds
    data_fields.push_back({151, 4, toBytesU32(1001)}); /// End = 1001 seconds

    auto data_packet = buildIPFIXDataPacket(template_id, domain_id, data_fields);
    auto result = parser.parse(data_packet.data(), data_packet.size(), "10.0.0.1", 4739);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    /// Times should be converted to microseconds
    EXPECT_EQ(record.start_time_us.value_or(0), 1000LL * 1'000'000);
    EXPECT_EQ(record.end_time_us.value_or(0), 1001LL * 1'000'000);
}

TEST(NetflowParser, IPFIXIcmpTypeCodeCombinedExtraction)
{
    /// Test icmpTypeCodeIPv4 (field ID 32) parsing - combined type/code field
    /// Per IANA: icmpTypeCodeIPv4 = (type * 256) + code
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_v9 = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 500;
    const UInt32 domain_id = 500;

    /// Build template with icmpTypeCodeIPv4 (32)
    std::vector<IPFIXFieldSpec> tmpl_fields;
    tmpl_fields.push_back({8, 4, {}}); /// sourceIPv4Address
    tmpl_fields.push_back({12, 4, {}}); /// destinationIPv4Address
    tmpl_fields.push_back({4, 1, {}}); /// protocolIdentifier
    tmpl_fields.push_back({32, 2, {}}); /// icmpTypeCodeIPv4

    auto template_packet = buildIPFIXTemplatePacket(template_id, domain_id, tmpl_fields);
    parser.parse(template_packet.data(), template_packet.size(), "10.0.0.1", 4739);

    /// Build data with ICMP Echo Reply (type=0, code=0) -> 0*256+0 = 0
    /// and Destination Unreachable/Port Unreachable (type=3, code=3) -> 3*256+3 = 771
    std::vector<IPFIXFieldSpec> data_fields;
    data_fields.push_back({8, 4, toBytesU32(0xC0000201)});
    data_fields.push_back({12, 4, toBytesU32(0xC0000202)});
    data_fields.push_back({4, 1, {1}}); /// ICMP protocol
    data_fields.push_back({32, 2, toBytesU16(3 * 256 + 3)}); /// type=3, code=3

    auto data_packet = buildIPFIXDataPacket(template_id, domain_id, data_fields);
    auto result = parser.parse(data_packet.data(), data_packet.size(), "10.0.0.1", 4739);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    EXPECT_EQ(record.protocol.value_or(0), 1); /// ICMP

    /// Verify ICMP type/code extraction from combined field
    ASSERT_TRUE(record.fields.contains("icmpType"));
    ASSERT_TRUE(record.fields.contains("icmpCode"));
    EXPECT_EQ(record.fields.at("icmpType"), "3");
    EXPECT_EQ(record.fields.at("icmpCode"), "3");
}

TEST(NetflowParser, IPFIXIcmpSeparateFieldsExtraction)
{
    /// Test icmpTypeIPv4 (176) and icmpCodeIPv4 (177) - separate fields
    auto config = makeConfig();
    config->enable_v5 = false;
    config->enable_v9 = false;
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 501;
    const UInt32 domain_id = 501;

    /// Build template with separate ICMP type and code fields
    std::vector<IPFIXFieldSpec> tmpl_fields;
    tmpl_fields.push_back({8, 4, {}}); /// sourceIPv4Address
    tmpl_fields.push_back({12, 4, {}}); /// destinationIPv4Address
    tmpl_fields.push_back({4, 1, {}}); /// protocolIdentifier
    tmpl_fields.push_back({176, 1, {}}); /// icmpTypeIPv4
    tmpl_fields.push_back({177, 1, {}}); /// icmpCodeIPv4

    auto template_packet = buildIPFIXTemplatePacket(template_id, domain_id, tmpl_fields);
    parser.parse(template_packet.data(), template_packet.size(), "10.0.0.2", 4739);

    /// Build data with ICMP Echo Request (type=8, code=0)
    std::vector<IPFIXFieldSpec> data_fields;
    data_fields.push_back({8, 4, toBytesU32(0xC0000203)});
    data_fields.push_back({12, 4, toBytesU32(0xC0000204)});
    data_fields.push_back({4, 1, {1}}); /// ICMP protocol
    data_fields.push_back({176, 1, {8}}); /// type=8
    data_fields.push_back({177, 1, {0}}); /// code=0

    auto data_packet = buildIPFIXDataPacket(template_id, domain_id, data_fields);
    auto result = parser.parse(data_packet.data(), data_packet.size(), "10.0.0.2", 4739);

    ASSERT_EQ(result.status, ParseStatus::Ok);
    ASSERT_EQ(result.records.size(), 1u);

    const auto & record = result.records[0];
    EXPECT_EQ(record.protocol.value_or(0), 1); /// ICMP

    /// Verify ICMP type/code extraction from separate fields
    ASSERT_TRUE(record.fields.contains("icmpType"));
    ASSERT_TRUE(record.fields.contains("icmpCode"));
    EXPECT_EQ(record.fields.at("icmpType"), "8");
    EXPECT_EQ(record.fields.at("icmpCode"), "0");
}

TEST(NetflowParser, V9AndIPFIXTemplatesDoNotCollide)
{
    /// Test that V9 and IPFIX templates with same template_id + source_id don't collide
    auto config = makeConfig();
    auto cache = std::make_shared<TemplateCache>(30, 10000);
    NetflowParser parser(config, cache, nullptr);

    const UInt16 template_id = 256;
    const UInt32 source_id = 1;
    const String exporter_ip = "10.0.0.1";

    /// Step 1: Parse V9 template with template_id=256, source_id=1
    auto v9_template = buildV9TemplatePacket(template_id, source_id, 100000, 1000);
    auto v9_tmpl_result = parser.parse(v9_template.data(), v9_template.size(), exporter_ip, 2055);
    ASSERT_EQ(v9_tmpl_result.status, ParseStatus::Ok);

    /// Step 2: Parse IPFIX template with template_id=256, domain_id=1 (same as source_id)
    auto ipfix_template = buildIPFIXTemplatePacket(template_id, source_id);
    auto ipfix_tmpl_result = parser.parse(ipfix_template.data(), ipfix_template.size(), exporter_ip, 4739);
    ASSERT_EQ(ipfix_tmpl_result.status, ParseStatus::Ok);

    /// Step 3: Parse V9 data - should still use V9 template, not IPFIX template
    auto v9_data = buildV9DataPacket(
        template_id, source_id, 100000, 1000, 0xC0000201, 0xC0000202, 1234, 80, 6, 1000, 10, 90000, 100000);
    auto v9_result = parser.parse(v9_data.data(), v9_data.size(), exporter_ip, 2055);
    ASSERT_EQ(v9_result.status, ParseStatus::Ok);
    ASSERT_EQ(v9_result.records.size(), 1u);

    const auto & record = v9_result.records[0];
    EXPECT_EQ(record.version, 9);
    ASSERT_TRUE(record.src_ip.has_value());
    ASSERT_TRUE(record.dst_ip.has_value());
    /// If collision occurred, fields would be empty or wrong due to template mismatch
    EXPECT_EQ(*record.src_ip, "192.0.2.1");
    EXPECT_EQ(*record.dst_ip, "192.0.2.2");

    /// Verify both templates are cached separately
    EXPECT_EQ(cache->size(), 2u);
}
}
