#include <ExternalProtocols/Netflow/NetflowParser.h>

#include <Common/formatIPv6.h>
#include <Common/logger_useful.h>

#include <fmt/format.h>

#include <charconv>
#include <span>

namespace DB::Netflow
{

namespace
{

constexpr UInt16 NETFLOW_V5_HEADER_SIZE = 24;
constexpr UInt16 NETFLOW_V5_RECORD_SIZE = 48;

enum class FieldKind
{
    Unsigned,
    IPv4,
    IPv6,
    Mac,
    String /// For text/octetArray IEs like interfaceName, applicationName, etc.
};

enum class CoreHint
{
    None,
    SrcIPv4,
    SrcIPv6,
    DstIPv4,
    DstIPv6,
    SrcPort,
    DstPort,
    Protocol,
    Tos,
    TcpFlags,
    SrcAs,
    DstAs,
    NextHopIPv4,
    NextHopIPv6,
    InputIf,
    OutputIf,
    SrcVlan,
    DstVlan,
    BytesDelta,
    BytesPostDelta,
    BytesTotal,
    PacketsDelta,
    PacketsPostDelta,
    PacketsTotal,
    StartSysUptimeMs,
    EndSysUptimeMs,
    StartSeconds,
    EndSeconds,
    StartMilliseconds,
    EndMilliseconds,
    StartMicroseconds,
    EndMicroseconds,
    /// ICMP fields for V9/IPFIX
    IcmpTypeCodeIPv4,
    IcmpTypeIPv4,
    IcmpCodeIPv4,
    IcmpTypeCodeIPv6,
    IcmpTypeIPv6,
    IcmpCodeIPv6
};

struct FieldInfo
{
    String name;
    FieldKind kind = FieldKind::Unsigned;
    CoreHint hint = CoreHint::None;
};

enum class CounterPriority
{
    None = 0,
    Total = 1,
    PostDelta = 2,
    Delta = 3
};

struct CounterCandidate
{
    std::optional<UInt64> value;
    CounterPriority priority = CounterPriority::None;
};

struct TimeCandidate
{
    std::optional<Int64> time_us;
    int precision = 0;
};

bool readUInt16(const char *& pos, const char * end, UInt16 & value)
{
    if (end - pos < 2)
        return false;
    value = (static_cast<UInt16>(static_cast<unsigned char>(pos[0])) << 8) | static_cast<UInt16>(static_cast<unsigned char>(pos[1]));
    pos += 2;
    return true;
}

bool readUInt32(const char *& pos, const char * end, UInt32 & value)
{
    if (end - pos < 4)
        return false;
    value = (static_cast<UInt32>(static_cast<unsigned char>(pos[0])) << 24)
        | (static_cast<UInt32>(static_cast<unsigned char>(pos[1])) << 16) | (static_cast<UInt32>(static_cast<unsigned char>(pos[2])) << 8)
        | static_cast<UInt32>(static_cast<unsigned char>(pos[3]));
    pos += 4;
    return true;
}

bool readBytes(const char *& pos, const char * end, size_t size, const UInt8 *& data)
{
    if (static_cast<size_t>(end - pos) < size)
        return false;
    data = reinterpret_cast<const UInt8 *>(pos);
    pos += size;
    return true;
}

String formatIPv4(UInt32 addr)
{
    return fmt::format("{}.{}.{}.{}", (addr >> 24) & 0xFF, (addr >> 16) & 0xFF, (addr >> 8) & 0xFF, addr & 0xFF);
}

String formatIPv6(std::span<const UInt8> addr)
{
    if (addr.size() < IPV6_BINARY_LENGTH)
        return {};

    std::array<unsigned char, IPV6_BINARY_LENGTH> bytes{};
    std::memcpy(bytes.data(), addr.data(), bytes.size());

    char buffer[IPV6_MAX_TEXT_LENGTH + 1];
    char * pos = buffer;
    DB::formatIPv6(bytes.data(), pos);
    *pos = '\0';
    return String(buffer);
}

String formatMAC(const UInt8 * addr)
{
    return fmt::format(
        "{:02x}:{:02x}:{:02x}:{:02x}:{:02x}:{:02x}",
        static_cast<unsigned>(addr[0]),
        static_cast<unsigned>(addr[1]),
        static_cast<unsigned>(addr[2]),
        static_cast<unsigned>(addr[3]),
        static_cast<unsigned>(addr[4]),
        static_cast<unsigned>(addr[5]));
}

String formatNumber(const UInt8 * data, size_t length)
{
    if (length == 0)
        return {};

    if (length <= sizeof(UInt64))
    {
        UInt64 value = 0;
        for (size_t i = 0; i < length; ++i)
            value = (value << 8) | static_cast<UInt64>(data[i]);
        return std::to_string(value);
    }

    static constexpr char hex[] = "0123456789abcdef";
    String out;
    out.reserve(length * 2);
    for (size_t i = 0; i < length; ++i)
    {
        out.push_back(hex[data[i] >> 4]);
        out.push_back(hex[data[i] & 0x0F]);
    }
    return out;
}

void updateCounter(CounterCandidate & candidate, UInt64 value, CounterPriority priority)
{
    if (!candidate.value || priority > candidate.priority)
    {
        candidate.value = value;
        candidate.priority = priority;
    }
}

void updateTimeCandidate(TimeCandidate & candidate, Int64 value_us, int precision)
{
    if (!candidate.time_us || precision > candidate.precision)
    {
        candidate.time_us = value_us;
        candidate.precision = precision;
    }
}

/// Efficient string-to-number conversion using std::from_chars (C++17/23)
/// Returns 0 on failure, avoiding exception overhead from std::stoul/stoull
template <typename T>
T safeStou(const String & s)
{
    if (s.empty())
        return 0;
    T value = 0;
    auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), value);
    return ec == std::errc{} ? value : 0;
}

std::optional<Int64> safeStoll(const String & s)
{
    if (s.empty())
        return std::nullopt;
    Int64 value = 0;
    auto [ptr, ec] = std::from_chars(s.data(), s.data() + s.size(), value);
    return ec == std::errc{} ? std::optional<Int64>(value) : std::nullopt;
}

void setIp(String value, UInt8 version, std::optional<String> & dst, std::optional<UInt8> & ip_version)
{
    if (!dst)
    {
        dst = std::move(value);
        ip_version = version;
        return;
    }

    if (version == 6 && (!ip_version || *ip_version != 6))
    {
        dst = std::move(value);
        ip_version = version;
    }
}

void setNextHop(String value, UInt8 version, std::optional<String> & dst, std::optional<UInt8> & ip_version)
{
    if (!dst)
    {
        dst = std::move(value);
        ip_version = version;
        return;
    }

    if (version == 6 && (!ip_version || *ip_version != 6))
    {
        dst = std::move(value);
        ip_version = version;
    }
}

String makeEnterpriseFieldName(UInt32 enterprise_id, UInt16 type)
{
    return fmt::format("e{}_{}", enterprise_id, type);
}

const std::unordered_map<UInt16, FieldInfo> & v9FieldMap()
{
    static const std::unordered_map<UInt16, FieldInfo> map = {
        {1, {"inBytes", FieldKind::Unsigned, CoreHint::BytesDelta}},
        {2, {"inPkts", FieldKind::Unsigned, CoreHint::PacketsDelta}},
        {4, {"protocol", FieldKind::Unsigned, CoreHint::Protocol}},
        {5, {"srcTos", FieldKind::Unsigned, CoreHint::Tos}},
        {6, {"tcpFlags", FieldKind::Unsigned, CoreHint::TcpFlags}},
        {7, {"l4SrcPort", FieldKind::Unsigned, CoreHint::SrcPort}},
        {8, {"ipv4SrcAddr", FieldKind::IPv4, CoreHint::SrcIPv4}},
        {9, {"srcMask", FieldKind::Unsigned, CoreHint::None}},
        {10, {"inputSnmp", FieldKind::Unsigned, CoreHint::InputIf}},
        {11, {"l4DstPort", FieldKind::Unsigned, CoreHint::DstPort}},
        {12, {"ipv4DstAddr", FieldKind::IPv4, CoreHint::DstIPv4}},
        {13, {"dstMask", FieldKind::Unsigned, CoreHint::None}},
        {14, {"outputSnmp", FieldKind::Unsigned, CoreHint::OutputIf}},
        {15, {"ipv4NextHop", FieldKind::IPv4, CoreHint::NextHopIPv4}},
        {16, {"srcAs", FieldKind::Unsigned, CoreHint::SrcAs}},
        {17, {"dstAs", FieldKind::Unsigned, CoreHint::DstAs}},
        {21, {"lastSwitched", FieldKind::Unsigned, CoreHint::EndSysUptimeMs}},
        {22, {"firstSwitched", FieldKind::Unsigned, CoreHint::StartSysUptimeMs}},
        {23, {"postOctetDeltaCount", FieldKind::Unsigned, CoreHint::BytesPostDelta}},
        {24, {"postPacketDeltaCount", FieldKind::Unsigned, CoreHint::PacketsPostDelta}},
        {27, {"ipv6SrcAddr", FieldKind::IPv6, CoreHint::SrcIPv6}},
        {28, {"ipv6DstAddr", FieldKind::IPv6, CoreHint::DstIPv6}},
        {58, {"srcVlan", FieldKind::Unsigned, CoreHint::SrcVlan}},
        {59, {"dstVlan", FieldKind::Unsigned, CoreHint::DstVlan}},
        {62, {"ipv6NextHop", FieldKind::IPv6, CoreHint::NextHopIPv6}},
    };
    return map;
}

const std::unordered_map<UInt16, FieldInfo> & ipfixFieldMap()
{
    static const std::unordered_map<UInt16, FieldInfo> map = {
        {1, {"octetDeltaCount", FieldKind::Unsigned, CoreHint::BytesDelta}},
        {2, {"packetDeltaCount", FieldKind::Unsigned, CoreHint::PacketsDelta}},
        {3, {"deltaFlowCount", FieldKind::Unsigned, CoreHint::None}},
        {4, {"protocolIdentifier", FieldKind::Unsigned, CoreHint::Protocol}},
        {5, {"ipClassOfService", FieldKind::Unsigned, CoreHint::Tos}},
        {6, {"tcpControlBits", FieldKind::Unsigned, CoreHint::TcpFlags}},
        {7, {"sourceTransportPort", FieldKind::Unsigned, CoreHint::SrcPort}},
        {8, {"sourceIPv4Address", FieldKind::IPv4, CoreHint::SrcIPv4}},
        {9, {"sourceIPv4PrefixLength", FieldKind::Unsigned, CoreHint::None}},
        {10, {"ingressInterface", FieldKind::Unsigned, CoreHint::InputIf}},
        {11, {"destinationTransportPort", FieldKind::Unsigned, CoreHint::DstPort}},
        {12, {"destinationIPv4Address", FieldKind::IPv4, CoreHint::DstIPv4}},
        {13, {"destinationIPv4PrefixLength", FieldKind::Unsigned, CoreHint::None}},
        {14, {"egressInterface", FieldKind::Unsigned, CoreHint::OutputIf}},
        {15, {"ipNextHopIPv4Address", FieldKind::IPv4, CoreHint::NextHopIPv4}},
        {16, {"bgpSourceAsNumber", FieldKind::Unsigned, CoreHint::SrcAs}},
        {17, {"bgpDestinationAsNumber", FieldKind::Unsigned, CoreHint::DstAs}},
        {18, {"bgpNextHopIPv4Address", FieldKind::IPv4, CoreHint::None}},
        {19, {"postMCastPacketDeltaCount", FieldKind::Unsigned, CoreHint::None}},
        {20, {"postMCastOctetDeltaCount", FieldKind::Unsigned, CoreHint::None}},
        {21, {"flowEndSysUpTime", FieldKind::Unsigned, CoreHint::EndSysUptimeMs}},
        {22, {"flowStartSysUpTime", FieldKind::Unsigned, CoreHint::StartSysUptimeMs}},
        {23, {"postOctetDeltaCount", FieldKind::Unsigned, CoreHint::BytesPostDelta}},
        {24, {"postPacketDeltaCount", FieldKind::Unsigned, CoreHint::PacketsPostDelta}},
        {25, {"minimumIpTotalLength", FieldKind::Unsigned, CoreHint::None}},
        {26, {"maximumIpTotalLength", FieldKind::Unsigned, CoreHint::None}},
        {27, {"sourceIPv6Address", FieldKind::IPv6, CoreHint::SrcIPv6}},
        {28, {"destinationIPv6Address", FieldKind::IPv6, CoreHint::DstIPv6}},
        {29, {"sourceIPv6PrefixLength", FieldKind::Unsigned, CoreHint::None}},
        {30, {"destinationIPv6PrefixLength", FieldKind::Unsigned, CoreHint::None}},
        {31, {"flowLabelIPv6", FieldKind::Unsigned, CoreHint::None}},
        {32, {"icmpTypeCodeIPv4", FieldKind::Unsigned, CoreHint::IcmpTypeCodeIPv4}},
        {33, {"igmpType", FieldKind::Unsigned, CoreHint::None}},
        {36, {"flowActiveTimeout", FieldKind::Unsigned, CoreHint::None}},
        {37, {"flowIdleTimeout", FieldKind::Unsigned, CoreHint::None}},
        {40, {"exportedOctetTotalCount", FieldKind::Unsigned, CoreHint::None}},
        {41, {"exportedMessageTotalCount", FieldKind::Unsigned, CoreHint::None}},
        {42, {"exportedFlowRecordTotalCount", FieldKind::Unsigned, CoreHint::None}},
        {44, {"sourceIPv4Prefix", FieldKind::IPv4, CoreHint::None}},
        {45, {"destinationIPv4Prefix", FieldKind::IPv4, CoreHint::None}},
        {52, {"minimumTTL", FieldKind::Unsigned, CoreHint::None}},
        {53, {"maximumTTL", FieldKind::Unsigned, CoreHint::None}},
        {54, {"fragmentIdentification", FieldKind::Unsigned, CoreHint::None}},
        {55, {"postIpClassOfService", FieldKind::Unsigned, CoreHint::None}},
        {56, {"sourceMacAddress", FieldKind::Mac, CoreHint::None}},
        {58, {"vlanId", FieldKind::Unsigned, CoreHint::SrcVlan}},
        {59, {"postVlanId", FieldKind::Unsigned, CoreHint::DstVlan}},
        {60, {"ipVersion", FieldKind::Unsigned, CoreHint::None}},
        {61, {"flowDirection", FieldKind::Unsigned, CoreHint::None}},
        {62, {"ipNextHopIPv6Address", FieldKind::IPv6, CoreHint::NextHopIPv6}},
        {70, {"mplsTopLabelStackSection", FieldKind::Unsigned, CoreHint::None}},
        {80, {"destinationMacAddress", FieldKind::Mac, CoreHint::None}},
        {81, {"postSourceMacAddress", FieldKind::Mac, CoreHint::None}},
        {82, {"interfaceName", FieldKind::String, CoreHint::None}},
        {83, {"interfaceDescription", FieldKind::String, CoreHint::None}},
        {85, {"octetTotalCount", FieldKind::Unsigned, CoreHint::BytesTotal}},
        {86, {"packetTotalCount", FieldKind::Unsigned, CoreHint::PacketsTotal}},
        {88, {"fragmentOffset", FieldKind::Unsigned, CoreHint::None}},
        {89, {"forwardingStatus", FieldKind::Unsigned, CoreHint::None}},
        {94, {"applicationDescription", FieldKind::String, CoreHint::None}},
        {95, {"applicationId", FieldKind::Unsigned, CoreHint::None}},
        {96, {"applicationName", FieldKind::String, CoreHint::None}},
        {128, {"bgpNextAdjacentAsNumber", FieldKind::Unsigned, CoreHint::None}},
        {129, {"bgpPrevAdjacentAsNumber", FieldKind::Unsigned, CoreHint::None}},
        {130, {"exporterIPv4Address", FieldKind::IPv4, CoreHint::None}},
        {131, {"exporterIPv6Address", FieldKind::IPv6, CoreHint::None}},
        {132, {"droppedOctetDeltaCount", FieldKind::Unsigned, CoreHint::None}},
        {133, {"droppedPacketDeltaCount", FieldKind::Unsigned, CoreHint::None}},
        {136, {"flowEndReason", FieldKind::Unsigned, CoreHint::None}},
        {138, {"observationPointId", FieldKind::Unsigned, CoreHint::None}},
        {139, {"icmpTypeCodeIPv6", FieldKind::Unsigned, CoreHint::IcmpTypeCodeIPv6}},
        {145, {"templateId", FieldKind::Unsigned, CoreHint::None}},
        {147, {"wlanSSID", FieldKind::String, CoreHint::None}},
        {148, {"flowId", FieldKind::Unsigned, CoreHint::None}},
        {149, {"observationDomainId", FieldKind::Unsigned, CoreHint::None}},
        {150, {"flowStartSeconds", FieldKind::Unsigned, CoreHint::StartSeconds}},
        {151, {"flowEndSeconds", FieldKind::Unsigned, CoreHint::EndSeconds}},
        {152, {"flowStartMilliseconds", FieldKind::Unsigned, CoreHint::StartMilliseconds}},
        {153, {"flowEndMilliseconds", FieldKind::Unsigned, CoreHint::EndMilliseconds}},
        {154, {"flowStartMicroseconds", FieldKind::Unsigned, CoreHint::StartMicroseconds}},
        {155, {"flowEndMicroseconds", FieldKind::Unsigned, CoreHint::EndMicroseconds}},
        {156, {"flowStartNanoseconds", FieldKind::Unsigned, CoreHint::None}},
        {157, {"flowEndNanoseconds", FieldKind::Unsigned, CoreHint::None}},
        /// ICMP type and code fields (separate fields, not combined)
        {176, {"icmpTypeIPv4", FieldKind::Unsigned, CoreHint::IcmpTypeIPv4}},
        {177, {"icmpCodeIPv4", FieldKind::Unsigned, CoreHint::IcmpCodeIPv4}},
        {178, {"icmpTypeIPv6", FieldKind::Unsigned, CoreHint::IcmpTypeIPv6}},
        {179, {"icmpCodeIPv6", FieldKind::Unsigned, CoreHint::IcmpCodeIPv6}},
    };
    return map;
}

FieldInfo lookupField(UInt16 version, UInt16 type, UInt32 enterprise_id)
{
    if (enterprise_id != 0)
        return {makeEnterpriseFieldName(enterprise_id, type), FieldKind::Unsigned, CoreHint::None};

    if (version == 9)
    {
        if (auto it = v9FieldMap().find(type); it != v9FieldMap().end())
            return it->second;
        return {fmt::format("field_{}", type), FieldKind::Unsigned, CoreHint::None};
    }

    if (version == 10)
    {
        if (auto it = ipfixFieldMap().find(type); it != ipfixFieldMap().end())
            return it->second;
        return {fmt::format("field_{}", type), FieldKind::Unsigned, CoreHint::None};
    }

    return {fmt::format("field_{}", type), FieldKind::Unsigned, CoreHint::None};
}

}

NetflowParser::NetflowParser(NetflowInputConfigPtr config_, std::shared_ptr<TemplateCache> template_cache_, LoggerPtr logger_)
    : config(std::move(config_)), template_cache(std::move(template_cache_)), logger(logger_ ? logger_ : getLogger("NetflowParser"))
{
}

ParseResult NetflowParser::parse(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port)
{
    if (size < 2)
        return {{}, ParseStatus::MalformedPacket};

    const char * pos = data;
    const char * end = data + size;
    UInt16 version = 0;
    if (!readUInt16(pos, end, version))
        return {{}, ParseStatus::MalformedPacket};

    if (version == 5)
        return parseV5(data, size, exporter_ip, exporter_port);

    if (version == 9)
        return parseV9(data, size, exporter_ip, exporter_port);

    if (version == 10)
        return parseIPFIX(data, size, exporter_ip, exporter_port);

    return {{}, ParseStatus::UnsupportedVersion};
}

ParseResult NetflowParser::parseV5(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port)
{
    if (!config || !config->enable_v5)
        return {{}, ParseStatus::UnsupportedVersion};

    if (size < NETFLOW_V5_HEADER_SIZE)
        return {{}, ParseStatus::MalformedPacket};

    const char * pos = data;
    const char * end = data + size;

    UInt16 version = 0;
    UInt16 count = 0;
    UInt32 sys_uptime_ms = 0;
    UInt32 unix_secs = 0;
    UInt32 unix_nsecs = 0;
    UInt32 flow_sequence = 0;
    UInt16 sampling_interval = 0;
    UInt8 engine_type = 0;
    UInt8 engine_id = 0;

    if (!readUInt16(pos, end, version) || !readUInt16(pos, end, count) || !readUInt32(pos, end, sys_uptime_ms)
        || !readUInt32(pos, end, unix_secs) || !readUInt32(pos, end, unix_nsecs) || !readUInt32(pos, end, flow_sequence))
        return {{}, ParseStatus::MalformedPacket};

    static_cast<void>(version);

    if (end - pos < 4)
        return {{}, ParseStatus::MalformedPacket};

    engine_type = static_cast<UInt8>(pos[0]);
    engine_id = static_cast<UInt8>(pos[1]);
    sampling_interval
        = (static_cast<UInt16>(static_cast<unsigned char>(pos[2])) << 8) | static_cast<UInt16>(static_cast<unsigned char>(pos[3]));
    pos += 4;

    const size_t expected_size = NETFLOW_V5_HEADER_SIZE + static_cast<size_t>(count) * NETFLOW_V5_RECORD_SIZE;
    if (size < expected_size)
        return {{}, ParseStatus::MalformedPacket};

    const Int64 export_time_us = static_cast<Int64>(unix_secs) * 1'000'000 + static_cast<Int64>(unix_nsecs) / 1000;
    const Int64 boot_time_us = export_time_us - static_cast<Int64>(sys_uptime_ms) * 1000;
    const String src_ip_port = fmt::format("udp:{}:{}", exporter_ip, exporter_port);
    std::optional<String> raw_payload;
    if (config && config->emit_raw)
        raw_payload = std::string(data, size);

    std::vector<FlowRecord> records;
    records.reserve(count);

    for (UInt16 i = 0; i < count; ++i)
    {
        if (static_cast<size_t>(end - pos) < NETFLOW_V5_RECORD_SIZE)
            break;

        const char * rec = pos;
        pos += NETFLOW_V5_RECORD_SIZE;

        const char * rec_end = rec + NETFLOW_V5_RECORD_SIZE;
        UInt32 srcaddr = 0;
        UInt32 dstaddr = 0;
        UInt32 nexthop = 0;
        UInt16 input = 0;
        UInt16 output = 0;
        UInt32 dPkts = 0;
        UInt32 dOctets = 0;
        UInt32 first = 0;
        UInt32 last = 0;
        UInt16 srcport = 0;
        UInt16 dstport = 0;
        UInt8 tcp_flags = 0;
        UInt8 prot = 0;
        UInt8 tos = 0;
        UInt16 src_as = 0;
        UInt16 dst_as = 0;
        UInt8 src_mask = 0;
        UInt8 dst_mask = 0;

        const char * rec_pos = rec;
        if (!readUInt32(rec_pos, rec_end, srcaddr) || !readUInt32(rec_pos, rec_end, dstaddr) || !readUInt32(rec_pos, rec_end, nexthop)
            || !readUInt16(rec_pos, rec_end, input) || !readUInt16(rec_pos, rec_end, output) || !readUInt32(rec_pos, rec_end, dPkts)
            || !readUInt32(rec_pos, rec_end, dOctets) || !readUInt32(rec_pos, rec_end, first) || !readUInt32(rec_pos, rec_end, last)
            || !readUInt16(rec_pos, rec_end, srcport) || !readUInt16(rec_pos, rec_end, dstport))
            return {{}, ParseStatus::MalformedPacket};

        if (rec_end - rec_pos < 1 + 1 + 1 + 1 + 2 + 2 + 1 + 1 + 2)
            return {{}, ParseStatus::MalformedPacket};

        rec_pos += 1; /// pad1
        tcp_flags = static_cast<UInt8>(rec_pos[0]);
        prot = static_cast<UInt8>(rec_pos[1]);
        tos = static_cast<UInt8>(rec_pos[2]);
        src_as = (static_cast<UInt16>(static_cast<unsigned char>(rec_pos[3])) << 8)
            | static_cast<UInt16>(static_cast<unsigned char>(rec_pos[4]));
        dst_as = (static_cast<UInt16>(static_cast<unsigned char>(rec_pos[5])) << 8)
            | static_cast<UInt16>(static_cast<unsigned char>(rec_pos[6]));
        src_mask = static_cast<UInt8>(rec_pos[7]);
        dst_mask = static_cast<UInt8>(rec_pos[8]);

        FlowRecord record;
        record.version = 5;
        record.src_ip_port = src_ip_port;
        record.src_ip = formatIPv4(srcaddr);
        record.dst_ip = formatIPv4(dstaddr);
        record.ip_version = 4;
        record.next_hop = formatIPv4(nexthop);
        record.src_port = srcport;
        record.dst_port = dstport;

        /// Extract ICMP type/code from dstport when protocol is ICMP (1)
        /// Per Cribl/Cisco spec: dstport = (ICMP type * 256) + ICMP code
        if (prot == 1)
        {
            record.fields["icmpType"] = std::to_string(dstport >> 8);
            record.fields["icmpCode"] = std::to_string(dstport & 0xFF);
        }
        record.protocol = prot;
        record.tcp_flags = tcp_flags;
        record.tos = tos;
        record.src_as = src_as;
        record.dst_as = dst_as;
        record.input_if_index = input;
        record.output_if_index = output;
        record.bytes = dOctets;
        record.packets = dPkts;

        const Int64 start_time_us = boot_time_us + static_cast<Int64>(first) * 1000;
        const Int64 end_time_us = boot_time_us + static_cast<Int64>(last) * 1000;
        record.start_time_us = start_time_us;
        record.end_time_us = end_time_us;
        record.time_us = end_time_us > 0 ? end_time_us : export_time_us;
        if (end_time_us >= start_time_us)
            record.duration_ms = static_cast<UInt64>((end_time_us - start_time_us) / 1000);

        record.fields["srcaddr"] = record.src_ip.value_or("");
        record.fields["dstaddr"] = record.dst_ip.value_or("");
        record.fields["nexthop"] = record.next_hop.value_or("");
        record.fields["input"] = std::to_string(input);
        record.fields["output"] = std::to_string(output);
        record.fields["dPkts"] = std::to_string(dPkts);
        record.fields["dOctets"] = std::to_string(dOctets);
        record.fields["first"] = std::to_string(first);
        record.fields["last"] = std::to_string(last);
        record.fields["srcport"] = std::to_string(srcport);
        record.fields["dstport"] = std::to_string(dstport);
        record.fields["tcp_flags"] = std::to_string(tcp_flags);
        record.fields["prot"] = std::to_string(prot);
        record.fields["tos"] = std::to_string(tos);
        record.fields["src_as"] = std::to_string(src_as);
        record.fields["dst_as"] = std::to_string(dst_as);
        record.fields["src_mask"] = std::to_string(src_mask);
        record.fields["dst_mask"] = std::to_string(dst_mask);
        record.fields["flowSequence"] = std::to_string(flow_sequence);
        record.fields["engineType"] = std::to_string(engine_type);
        record.fields["engineId"] = std::to_string(engine_id);
        record.fields["samplingInterval"] = std::to_string(sampling_interval);
        record.netflow_raw = raw_payload;

        records.push_back(std::move(record));
    }

    return {std::move(records), ParseStatus::Ok};
}

ParseResult NetflowParser::parseV9(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port)
{
    if (!config || !config->enable_v9)
        return {{}, ParseStatus::UnsupportedVersion};

    const char * pos = data;
    const char * end = data + size;

    UInt16 version = 0;
    UInt16 count = 0;
    UInt32 sys_uptime_ms = 0;
    UInt32 unix_secs = 0;
    UInt32 sequence = 0;
    UInt32 source_id = 0;

    if (!readUInt16(pos, end, version) || !readUInt16(pos, end, count) || !readUInt32(pos, end, sys_uptime_ms)
        || !readUInt32(pos, end, unix_secs) || !readUInt32(pos, end, sequence) || !readUInt32(pos, end, source_id))
        return {{}, ParseStatus::MalformedPacket};

    static_cast<void>(version);
    static_cast<void>(count);
    static_cast<void>(sequence);

    const Int64 export_time_us = static_cast<Int64>(unix_secs) * 1'000'000;
    const Int64 boot_time_us = export_time_us - static_cast<Int64>(sys_uptime_ms) * 1000;
    const String src_ip_port = fmt::format("udp:{}:{}", exporter_ip, exporter_port);
    std::optional<String> raw_payload;
    if (config && config->emit_raw)
        raw_payload = std::string(data, size);

    std::vector<FlowRecord> records;

    while (pos + 4 <= end)
    {
        UInt16 set_id = 0;
        UInt16 length = 0;
        if (!readUInt16(pos, end, set_id) || !readUInt16(pos, end, length))
            return {{}, ParseStatus::MalformedPacket};

        if (length < 4 || pos + (length - 4) > end)
            return {{}, ParseStatus::MalformedPacket};

        const char * set_end = pos + (length - 4);

        if (set_id == 0 || set_id == 1)
        {
            while (pos + 4 <= set_end)
            {
                UInt16 template_id = 0;
                UInt16 field_count = 0;
                if (!readUInt16(pos, set_end, template_id))
                    break;

                if (set_id == 0)
                {
                    if (!readUInt16(pos, set_end, field_count))
                        break;
                }
                else
                {
                    UInt16 scope_len = 0;
                    UInt16 option_len = 0;
                    if (!readUInt16(pos, set_end, scope_len) || !readUInt16(pos, set_end, option_len))
                        break;
                    /// Per RFC 3954 Section 6.1: In NetFlow V9 Options Template,
                    /// scope_len and option_len represent the total length in bytes of
                    /// scope/option fields. Each field specifier is exactly 4 bytes
                    /// (2 bytes for type + 2 bytes for length), so we divide by 4
                    /// to get the total field count.
                    field_count = (scope_len + option_len) / 4;
                }

                std::vector<TemplateField> fields;
                fields.reserve(field_count);
                for (UInt16 i = 0; i < field_count; ++i)
                {
                    UInt16 type = 0;
                    UInt16 field_len = 0;
                    if (!readUInt16(pos, set_end, type) || !readUInt16(pos, set_end, field_len))
                        break;
                    const auto info = lookupField(9, type, 0);
                    fields.push_back({type, field_len, 0, info.name});
                }

                /// Only cache if we successfully parsed all expected fields
                if (fields.size() == field_count)
                {
                    Template tmpl;
                    tmpl.version = 9;
                    tmpl.template_id = template_id;
                    tmpl.source_id = source_id;
                    tmpl.exporter_ip = exporter_ip;
                    tmpl.fields = std::move(fields);
                    tmpl.last_refresh = std::chrono::steady_clock::now();
                    if (template_cache)
                        template_cache->put(tmpl);
                }
            }
        }
        else if (set_id >= 256)
        {
            TemplateKey key{9, set_id, source_id, exporter_ip};
            auto tmpl = template_cache ? template_cache->get(key) : std::nullopt;
            if (!tmpl)
            {
                /// Skip this FlowSet, continue parsing remaining FlowSets in the packet
                LOG_DEBUG(logger, "V9 FlowSet skipped: missing template_id={} source_id={} exporter={}", set_id, source_id, exporter_ip);
                pos = set_end;
                continue;
            }

            /// Calculate fixed record size for padding detection
            /// FlowSets are padded to 4-byte boundaries; we detect and skip padding bytes
            size_t template_record_size = 0;
            bool has_variable_length = false;
            for (const auto & field : tmpl->fields)
            {
                if (field.length == 0xFFFF)
                {
                    has_variable_length = true;
                    break;
                }
                template_record_size += field.length;
            }

            while (pos < set_end)
            {
                /// Check for padding: remaining bytes less than one record
                if (!has_variable_length && template_record_size > 0)
                {
                    size_t remaining = static_cast<size_t>(set_end - pos);
                    if (remaining < template_record_size)
                        break; /// Remaining bytes are padding, skip them
                }

                /// Guard against infinite loop if template has zero total size
                if (!has_variable_length && template_record_size == 0)
                    break;
                const char * rec_pos = pos;
                FlowRecord record;
                record.version = 9;
                record.src_ip_port = src_ip_port;
                record.netflow_raw = raw_payload;

                CounterCandidate bytes_candidate;
                CounterCandidate packets_candidate;
                TimeCandidate start_time;
                TimeCandidate end_time;
                std::optional<UInt32> start_uptime_ms;
                std::optional<UInt32> end_uptime_ms;
                std::optional<UInt8> next_hop_ip_version;

                bool parse_failed = false;

                for (const auto & field : tmpl->fields)
                {
                    UInt16 field_len = field.length;
                    UInt32 enterprise_id = field.enterprise_id;
                    const UInt8 * field_data = nullptr;

                    if (field_len == 0)
                        continue;

                    if (field_len == 0xFFFF)
                    {
                        if (rec_pos >= set_end)
                        {
                            parse_failed = true;
                            break;
                        }
                        UInt8 len1 = static_cast<UInt8>(*rec_pos);
                        rec_pos += 1;
                        if (len1 < 255)
                            field_len = len1;
                        else
                        {
                            UInt16 len2 = 0;
                            if (!readUInt16(rec_pos, set_end, len2))
                            {
                                parse_failed = true;
                                break;
                            }
                            field_len = len2;
                        }
                    }

                    if (!readBytes(rec_pos, set_end, field_len, field_data))
                    {
                        parse_failed = true;
                        break;
                    }

                    auto info = lookupField(9, field.type, enterprise_id);
                    String value;
                    switch (info.kind)
                    {
                        case FieldKind::IPv4:
                        {
                            if (field_len == 4)
                            {
                                UInt32 addr = 0;
                                const char * addr_pos = reinterpret_cast<const char *>(field_data);
                                const char * addr_end = addr_pos + 4;
                                readUInt32(addr_pos, addr_end, addr);
                                value = formatIPv4(addr);
                            }
                            break;
                        }
                        case FieldKind::IPv6:
                            if (field_len == 16)
                                value = formatIPv6(std::span<const UInt8>(field_data, field_len));
                            break;
                        case FieldKind::Mac:
                            if (field_len >= 6)
                                value = formatMAC(field_data);
                            break;
                        case FieldKind::Unsigned:
                            value = formatNumber(field_data, field_len);
                            break;
                        case FieldKind::String:
                            /// String/octetArray - store as UTF-8 text, trimming trailing nulls
                            if (field_len > 0)
                            {
                                size_t len = field_len;
                                while (len > 0 && field_data[len - 1] == 0)
                                    --len;
                                value = String(reinterpret_cast<const char *>(field_data), len);
                            }
                            break;
                    }

                    if (!value.empty())
                        record.fields[info.name] = value;

                    if (info.hint != CoreHint::None && !value.empty())
                    {
                        switch (info.hint)
                        {
                            case CoreHint::SrcIPv4:
                                setIp(value, 4, record.src_ip, record.ip_version);
                                break;
                            case CoreHint::SrcIPv6:
                                setIp(value, 6, record.src_ip, record.ip_version);
                                break;
                            case CoreHint::DstIPv4:
                                setIp(value, 4, record.dst_ip, record.ip_version);
                                break;
                            case CoreHint::DstIPv6:
                                setIp(value, 6, record.dst_ip, record.ip_version);
                                break;
                            case CoreHint::NextHopIPv4:
                                setNextHop(value, 4, record.next_hop, next_hop_ip_version);
                                break;
                            case CoreHint::NextHopIPv6:
                                setNextHop(value, 6, record.next_hop, next_hop_ip_version);
                                break;
                            case CoreHint::SrcPort:
                                record.src_port = safeStou<UInt16>(value);
                                break;
                            case CoreHint::DstPort:
                                record.dst_port = safeStou<UInt16>(value);
                                break;
                            case CoreHint::Protocol:
                                record.protocol = safeStou<UInt8>(value);
                                break;
                            case CoreHint::Tos:
                                record.tos = safeStou<UInt8>(value);
                                break;
                            case CoreHint::TcpFlags:
                                record.tcp_flags = safeStou<UInt8>(value);
                                break;
                            case CoreHint::SrcAs:
                                record.src_as = safeStou<UInt32>(value);
                                break;
                            case CoreHint::DstAs:
                                record.dst_as = safeStou<UInt32>(value);
                                break;
                            case CoreHint::InputIf:
                                record.input_if_index = safeStou<UInt32>(value);
                                break;
                            case CoreHint::OutputIf:
                                record.output_if_index = safeStou<UInt32>(value);
                                break;
                            case CoreHint::SrcVlan:
                                record.src_vlan = safeStou<UInt16>(value);
                                break;
                            case CoreHint::DstVlan:
                                record.dst_vlan = safeStou<UInt16>(value);
                                break;
                            case CoreHint::BytesDelta:
                                updateCounter(bytes_candidate, safeStou<UInt64>(value), CounterPriority::Delta);
                                break;
                            case CoreHint::BytesPostDelta:
                                updateCounter(bytes_candidate, safeStou<UInt64>(value), CounterPriority::PostDelta);
                                break;
                            case CoreHint::BytesTotal:
                                updateCounter(bytes_candidate, safeStou<UInt64>(value), CounterPriority::Total);
                                break;
                            case CoreHint::PacketsDelta:
                                updateCounter(packets_candidate, safeStou<UInt64>(value), CounterPriority::Delta);
                                break;
                            case CoreHint::PacketsPostDelta:
                                updateCounter(packets_candidate, safeStou<UInt64>(value), CounterPriority::PostDelta);
                                break;
                            case CoreHint::PacketsTotal:
                                updateCounter(packets_candidate, safeStou<UInt64>(value), CounterPriority::Total);
                                break;
                            case CoreHint::StartSysUptimeMs:
                                start_uptime_ms = safeStou<UInt32>(value);
                                break;
                            case CoreHint::EndSysUptimeMs:
                                end_uptime_ms = safeStou<UInt32>(value);
                                break;
                            /// ICMP field handlers - extract type/code and populate fields map
                            case CoreHint::IcmpTypeCodeIPv4:
                            case CoreHint::IcmpTypeCodeIPv6:
                            {
                                /// icmpTypeCode is encoded as (type * 256) + code
                                UInt16 type_code = safeStou<UInt16>(value);
                                record.fields["icmpType"] = std::to_string(type_code >> 8);
                                record.fields["icmpCode"] = std::to_string(type_code & 0xFF);
                                break;
                            }
                            case CoreHint::IcmpTypeIPv4:
                            case CoreHint::IcmpTypeIPv6:
                                record.fields["icmpType"] = value;
                                break;
                            case CoreHint::IcmpCodeIPv4:
                            case CoreHint::IcmpCodeIPv6:
                                record.fields["icmpCode"] = value;
                                break;
                            default:
                                break;
                        }
                    }
                }

                if (parse_failed)
                {
                    record.netflow_fail = true;
                    /// If no progress was made (variable-length template hit padding), skip this record
                    if (rec_pos == pos)
                        break;
                    rec_pos = set_end;
                }

                if (bytes_candidate.value)
                    record.bytes = *bytes_candidate.value;
                if (packets_candidate.value)
                    record.packets = *packets_candidate.value;

                if (!start_time.time_us && start_uptime_ms)
                    updateTimeCandidate(start_time, boot_time_us + static_cast<Int64>(*start_uptime_ms) * 1000, 1);
                if (!end_time.time_us && end_uptime_ms)
                    updateTimeCandidate(end_time, boot_time_us + static_cast<Int64>(*end_uptime_ms) * 1000, 1);

                record.start_time_us = start_time.time_us;
                record.end_time_us = end_time.time_us;
                if (record.end_time_us)
                    record.time_us = *record.end_time_us;
                else
                    record.time_us = export_time_us;

                if (record.start_time_us && record.end_time_us && *record.end_time_us >= *record.start_time_us)
                    record.duration_ms = static_cast<UInt64>((*record.end_time_us - *record.start_time_us) / 1000);

                records.push_back(std::move(record));
                pos = rec_pos;
            }
            /// Advance past any remaining padding bytes in the FlowSet
            pos = set_end;
        }
        else
        {
            pos = set_end;
        }
    }

    return {std::move(records), ParseStatus::Ok};
}

ParseResult NetflowParser::parseIPFIX(const char * data, size_t size, const String & exporter_ip, UInt16 exporter_port)
{
    if (!config || !config->enable_ipfix)
        return {{}, ParseStatus::UnsupportedVersion};

    const char * pos = data;
    const char * end = data + size;

    UInt16 version = 0;
    UInt16 length = 0;
    UInt32 export_time = 0;
    UInt32 sequence = 0;
    UInt32 domain_id = 0;

    if (!readUInt16(pos, end, version) || !readUInt16(pos, end, length) || !readUInt32(pos, end, export_time)
        || !readUInt32(pos, end, sequence) || !readUInt32(pos, end, domain_id))
        return {{}, ParseStatus::MalformedPacket};

    static_cast<void>(version);
    static_cast<void>(sequence);

    if (length < 16)
        return {{}, ParseStatus::MalformedPacket};

    if (length > size)
        return {{}, ParseStatus::MalformedPacket};
    end = data + length;

    const Int64 export_time_us = static_cast<Int64>(export_time) * 1'000'000;
    const String src_ip_port = fmt::format("udp:{}:{}", exporter_ip, exporter_port);
    std::optional<String> raw_payload;
    if (config && config->emit_raw)
        raw_payload = std::string(data, size);

    std::vector<FlowRecord> records;

    while (pos + 4 <= end)
    {
        UInt16 set_id = 0;
        UInt16 set_length = 0;
        if (!readUInt16(pos, end, set_id) || !readUInt16(pos, end, set_length))
            return {{}, ParseStatus::MalformedPacket};

        if (set_length < 4 || pos + (set_length - 4) > end)
            return {{}, ParseStatus::MalformedPacket};

        const char * set_end = pos + (set_length - 4);

        if (set_id == 2 || set_id == 3)
        {
            while (pos + 4 <= set_end)
            {
                UInt16 template_id = 0;
                UInt16 field_count = 0;
                if (!readUInt16(pos, set_end, template_id) || !readUInt16(pos, set_end, field_count))
                    break;

                /// For IPFIX Options Template (set_id == 3), we read scope_field_count
                /// but don't currently use it - scope fields identify the context (e.g., exporter, interface)
                /// for the option data. We parse all fields uniformly for now.
                UInt16 scope_field_count = 0;
                if (set_id == 3)
                {
                    if (!readUInt16(pos, set_end, scope_field_count))
                        break;
                }
                static_cast<void>(scope_field_count);

                std::vector<TemplateField> fields;
                fields.reserve(field_count);
                for (UInt16 i = 0; i < field_count; ++i)
                {
                    UInt16 type = 0;
                    UInt16 field_len = 0;
                    if (!readUInt16(pos, set_end, type) || !readUInt16(pos, set_end, field_len))
                        break;

                    UInt32 enterprise_id = 0;
                    if (type & 0x8000)
                    {
                        type &= 0x7FFF;
                        if (!readUInt32(pos, set_end, enterprise_id))
                            break;
                    }

                    const auto info = lookupField(10, type, enterprise_id);
                    fields.push_back({type, field_len, enterprise_id, info.name});
                }

                /// Only cache if we successfully parsed all expected fields
                if (fields.size() == field_count)
                {
                    Template tmpl;
                    tmpl.version = 10;
                    tmpl.template_id = template_id;
                    tmpl.source_id = domain_id;
                    tmpl.exporter_ip = exporter_ip;
                    tmpl.fields = std::move(fields);
                    tmpl.last_refresh = std::chrono::steady_clock::now();
                    if (template_cache)
                        template_cache->put(tmpl);
                }
            }
        }
        else if (set_id >= 256)
        {
            TemplateKey key{10, set_id, domain_id, exporter_ip};
            auto tmpl = template_cache ? template_cache->get(key) : std::nullopt;
            if (!tmpl)
            {
                /// Skip this FlowSet, continue parsing remaining FlowSets in the packet
                LOG_DEBUG(logger, "IPFIX FlowSet skipped: missing template_id={} domain_id={} exporter={}", set_id, domain_id, exporter_ip);
                pos = set_end;
                continue;
            }

            /// Calculate fixed record size for padding detection
            /// FlowSets are padded to 4-byte boundaries; we detect and skip padding bytes
            size_t template_record_size = 0;
            bool has_variable_length = false;
            for (const auto & field : tmpl->fields)
            {
                if (field.length == 0xFFFF)
                {
                    has_variable_length = true;
                    break;
                }
                template_record_size += field.length;
            }

            while (pos < set_end)
            {
                /// Check for padding: remaining bytes less than one record
                if (!has_variable_length && template_record_size > 0)
                {
                    size_t remaining = static_cast<size_t>(set_end - pos);
                    if (remaining < template_record_size)
                        break; /// Remaining bytes are padding, skip them
                }

                /// Guard against infinite loop if template has zero total size
                if (!has_variable_length && template_record_size == 0)
                    break;
                const char * rec_pos = pos;
                FlowRecord record;
                record.version = 10;
                record.src_ip_port = src_ip_port;
                record.netflow_raw = raw_payload;

                CounterCandidate bytes_candidate;
                CounterCandidate packets_candidate;
                TimeCandidate start_time;
                TimeCandidate end_time;
                std::optional<UInt32> start_uptime_ms;
                std::optional<UInt32> end_uptime_ms;
                std::optional<UInt8> next_hop_ip_version;
                bool parse_failed = false;

                for (const auto & field : tmpl->fields)
                {
                    UInt16 field_len = field.length;
                    UInt32 enterprise_id = field.enterprise_id;
                    const UInt8 * field_data = nullptr;

                    if (field_len == 0)
                        continue;

                    if (field_len == 0xFFFF)
                    {
                        if (rec_pos >= set_end)
                        {
                            parse_failed = true;
                            break;
                        }
                        UInt8 len1 = static_cast<UInt8>(*rec_pos);
                        rec_pos += 1;
                        if (len1 < 255)
                            field_len = len1;
                        else
                        {
                            UInt16 len2 = 0;
                            if (!readUInt16(rec_pos, set_end, len2))
                            {
                                parse_failed = true;
                                break;
                            }
                            field_len = len2;
                        }
                    }

                    if (!readBytes(rec_pos, set_end, field_len, field_data))
                    {
                        parse_failed = true;
                        break;
                    }

                    auto info = lookupField(10, field.type, enterprise_id);
                    String value;
                    switch (info.kind)
                    {
                        case FieldKind::IPv4:
                        {
                            if (field_len == 4)
                            {
                                UInt32 addr = 0;
                                const char * addr_pos = reinterpret_cast<const char *>(field_data);
                                const char * addr_end = addr_pos + 4;
                                readUInt32(addr_pos, addr_end, addr);
                                value = formatIPv4(addr);
                            }
                            break;
                        }
                        case FieldKind::IPv6:
                            if (field_len == 16)
                                value = formatIPv6(std::span<const UInt8>(field_data, field_len));
                            break;
                        case FieldKind::Mac:
                            if (field_len >= 6)
                                value = formatMAC(field_data);
                            break;
                        case FieldKind::Unsigned:
                            value = formatNumber(field_data, field_len);
                            break;
                        case FieldKind::String:
                            /// String/octetArray - store as UTF-8 text, trimming trailing nulls
                            if (field_len > 0)
                            {
                                size_t len = field_len;
                                while (len > 0 && field_data[len - 1] == 0)
                                    --len;
                                value = String(reinterpret_cast<const char *>(field_data), len);
                            }
                            break;
                    }

                    if (!value.empty())
                        record.fields[info.name] = value;

                    if (info.hint != CoreHint::None && !value.empty())
                    {
                        switch (info.hint)
                        {
                            case CoreHint::SrcIPv4:
                                setIp(value, 4, record.src_ip, record.ip_version);
                                break;
                            case CoreHint::SrcIPv6:
                                setIp(value, 6, record.src_ip, record.ip_version);
                                break;
                            case CoreHint::DstIPv4:
                                setIp(value, 4, record.dst_ip, record.ip_version);
                                break;
                            case CoreHint::DstIPv6:
                                setIp(value, 6, record.dst_ip, record.ip_version);
                                break;
                            case CoreHint::NextHopIPv4:
                                setNextHop(value, 4, record.next_hop, next_hop_ip_version);
                                break;
                            case CoreHint::NextHopIPv6:
                                setNextHop(value, 6, record.next_hop, next_hop_ip_version);
                                break;
                            case CoreHint::SrcPort:
                                record.src_port = safeStou<UInt16>(value);
                                break;
                            case CoreHint::DstPort:
                                record.dst_port = safeStou<UInt16>(value);
                                break;
                            case CoreHint::Protocol:
                                record.protocol = safeStou<UInt8>(value);
                                break;
                            case CoreHint::Tos:
                                record.tos = safeStou<UInt8>(value);
                                break;
                            case CoreHint::TcpFlags:
                                record.tcp_flags = safeStou<UInt8>(value);
                                break;
                            case CoreHint::SrcAs:
                                record.src_as = safeStou<UInt32>(value);
                                break;
                            case CoreHint::DstAs:
                                record.dst_as = safeStou<UInt32>(value);
                                break;
                            case CoreHint::InputIf:
                                record.input_if_index = safeStou<UInt32>(value);
                                break;
                            case CoreHint::OutputIf:
                                record.output_if_index = safeStou<UInt32>(value);
                                break;
                            case CoreHint::SrcVlan:
                                record.src_vlan = safeStou<UInt16>(value);
                                break;
                            case CoreHint::DstVlan:
                                record.dst_vlan = safeStou<UInt16>(value);
                                break;
                            case CoreHint::BytesDelta:
                                updateCounter(bytes_candidate, safeStou<UInt64>(value), CounterPriority::Delta);
                                break;
                            case CoreHint::BytesPostDelta:
                                updateCounter(bytes_candidate, safeStou<UInt64>(value), CounterPriority::PostDelta);
                                break;
                            case CoreHint::BytesTotal:
                                updateCounter(bytes_candidate, safeStou<UInt64>(value), CounterPriority::Total);
                                break;
                            case CoreHint::PacketsDelta:
                                updateCounter(packets_candidate, safeStou<UInt64>(value), CounterPriority::Delta);
                                break;
                            case CoreHint::PacketsPostDelta:
                                updateCounter(packets_candidate, safeStou<UInt64>(value), CounterPriority::PostDelta);
                                break;
                            case CoreHint::PacketsTotal:
                                updateCounter(packets_candidate, safeStou<UInt64>(value), CounterPriority::Total);
                                break;
                            case CoreHint::StartSeconds:
                                if (auto v = safeStoll(value))
                                    updateTimeCandidate(start_time, *v * 1'000'000, 1);
                                break;
                            case CoreHint::EndSeconds:
                                if (auto v = safeStoll(value))
                                    updateTimeCandidate(end_time, *v * 1'000'000, 1);
                                break;
                            case CoreHint::StartMilliseconds:
                                if (auto v = safeStoll(value))
                                    updateTimeCandidate(start_time, *v * 1000, 2);
                                break;
                            case CoreHint::EndMilliseconds:
                                if (auto v = safeStoll(value))
                                    updateTimeCandidate(end_time, *v * 1000, 2);
                                break;
                            case CoreHint::StartMicroseconds:
                                if (auto v = safeStoll(value))
                                    updateTimeCandidate(start_time, *v, 3);
                                break;
                            case CoreHint::EndMicroseconds:
                                if (auto v = safeStoll(value))
                                    updateTimeCandidate(end_time, *v, 3);
                                break;
                            case CoreHint::StartSysUptimeMs:
                                start_uptime_ms = safeStou<UInt32>(value);
                                break;
                            case CoreHint::EndSysUptimeMs:
                                end_uptime_ms = safeStou<UInt32>(value);
                                break;
                            /// ICMP field handlers - extract type/code and populate fields map
                            case CoreHint::IcmpTypeCodeIPv4:
                            case CoreHint::IcmpTypeCodeIPv6:
                            {
                                /// icmpTypeCode is encoded as (type * 256) + code
                                UInt16 type_code = safeStou<UInt16>(value);
                                record.fields["icmpType"] = std::to_string(type_code >> 8);
                                record.fields["icmpCode"] = std::to_string(type_code & 0xFF);
                                break;
                            }
                            case CoreHint::IcmpTypeIPv4:
                            case CoreHint::IcmpTypeIPv6:
                                record.fields["icmpType"] = value;
                                break;
                            case CoreHint::IcmpCodeIPv4:
                            case CoreHint::IcmpCodeIPv6:
                                record.fields["icmpCode"] = value;
                                break;
                            default:
                                break;
                        }
                    }
                }

                if (parse_failed)
                {
                    record.netflow_fail = true;
                    /// If no progress was made (variable-length template hit padding), skip this record
                    if (rec_pos == pos)
                        break;
                    rec_pos = set_end;
                }

                if (bytes_candidate.value)
                    record.bytes = *bytes_candidate.value;
                if (packets_candidate.value)
                    record.packets = *packets_candidate.value;

                record.start_time_us = start_time.time_us;
                record.end_time_us = end_time.time_us;

                /// Fallback to sysUpTime-derived timestamps if absolute times not present
                /// For IPFIX, flowStart/EndSysUpTime are relative to system boot time
                /// We approximate boot_time from export_time and sysUpTime values
                if (!record.start_time_us && start_uptime_ms)
                {
                    /// flowStartSysUpTime is ms since device boot; compute absolute time
                    /// export_time_us is our best reference for "now"
                    if (end_uptime_ms && *end_uptime_ms > 0)
                    {
                        /// Compute boot_time from end_uptime if available
                        Int64 boot_time_us = export_time_us - static_cast<Int64>(*end_uptime_ms) * 1000;
                        record.start_time_us = boot_time_us + static_cast<Int64>(*start_uptime_ms) * 1000;
                    }
                }
                if (!record.end_time_us && end_uptime_ms)
                {
                    /// flowEndSysUpTime should be very close to export_time
                    /// Use export_time as approximation
                    record.end_time_us = export_time_us;
                }

                if (record.end_time_us)
                    record.time_us = *record.end_time_us;
                else
                    record.time_us = export_time_us;

                if (record.start_time_us && record.end_time_us && *record.end_time_us >= *record.start_time_us)
                    record.duration_ms = static_cast<UInt64>((*record.end_time_us - *record.start_time_us) / 1000);

                records.push_back(std::move(record));
                pos = rec_pos;
            }
            /// Advance past any remaining padding bytes in the FlowSet
            pos = set_end;
        }
        else
        {
            pos = set_end;
        }
    }

    return {std::move(records), ParseStatus::Ok};
}

String NetflowParser::formatIPv4(UInt32 addr)
{
    return ::DB::Netflow::formatIPv4(addr);
}

String NetflowParser::formatIPv6(std::span<const UInt8> addr)
{
    return ::DB::Netflow::formatIPv6(addr);
}

String NetflowParser::formatMAC(const UInt8 * addr)
{
    return ::DB::Netflow::formatMAC(addr);
}

String NetflowParser::formatNumber(const UInt8 * data, size_t length)
{
    return ::DB::Netflow::formatNumber(data, length);
}

}
