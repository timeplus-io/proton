#pragma once

#include "agent.grpc.pb.h"
#include "agent_payload.grpc.pb.h"

#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/ZstdInflatingReadBuffer.h>
#include <IO/copyData.h>
#include <Common/PODArray.h>

#include <Poco/JSON/Parser.h>


namespace DB
{
class ReadBuffer;

namespace DDA
{
/// CollectorProc protobuf definition, Total Field Count: 143
/// - 1 hostname field
/// - 72 processes fields (complete Process message)
/// - 8 host fields (CollectorProc level)
// - 16 info/SystemInfo fields
/// - 2 group fields
/// - 40 containers fields (expanded addresses from 1 to 3 fields)
/// - 1 network_id field
/// - 1 container_host_type field
/// - 1 hint_mask field
/// (fields of CollectorRealTime is a subset to those of CollectorProc, therefore share the same field indices)
///
/// field index (ordered by proto field numbers):
/// hostname: 0, string (field=2)
/// processes.key: 1, uint32 (field=3)
/// processes.pid: 2, int32 (field=3)
/// processes.host.id: 3, int64 (field=3)
/// processes.host.org_id: 4, int32 (field=3)
/// processes.host.name: 5, string (field=3)
/// processes.host.all_tags: 6, array(string) (field=3)
/// processes.host.num_cpus: 7, int32 (field=3)
/// processes.host.total_memory: 8, int64 (field=3)
/// processes.host.tag_index: 9, int32 (field=3)
/// processes.host.tags_modified: 10, int64 (field=3)
/// processes.command.args: 11, array(string) (field=3)
/// processes.command.cwd: 12, string (field=3)
/// processes.command.root: 13, string (field=3)
/// processes.command.on_disk: 14, bool (field=3)
/// processes.command.ppid: 15, int32 (field=3)
/// processes.command.pgroup: 16, int32 (field=3)
/// processes.command.exe: 17, string (field=3)
/// processes.command.comm: 18, string (field=3)
/// processes.user.name: 19, string (field=3)
/// processes.user.uid: 20, int32 (field=3)
/// processes.user.gid: 21, int32 (field=3)
/// processes.user.euid: 22, int32 (field=3)
/// processes.user.egid: 23, int32 (field=3)
/// processes.user.suid: 24, int32 (field=3)
/// processes.user.sgid: 25, int32 (field=3)
/// processes.memory.rss: 26, uint64 (field=3)
/// processes.memory.vms: 27, uint64 (field=3)
/// processes.memory.swap: 28, uint64 (field=3)
/// processes.memory.shared: 29, uint64 (field=3)
/// processes.memory.text: 30, uint64 (field=3)
/// processes.memory.lib: 31, uint64 (field=3)
/// processes.memory.data: 32, uint64 (field=3)
/// processes.memory.dirty: 33, uint64 (field=3)
/// processes.cpu.last_cpu: 34, string (field=3)
/// processes.cpu.total_pct: 35, float64 (field=3)
/// processes.cpu.user_pct: 36, float64 (field=3)
/// processes.cpu.system_pct: 37, float64 (field=3)
/// processes.cpu.num_threads: 38, int32 (field=3)
/// processes.cpu.nice: 39, int32 (field=3)
/// processes.cpu.user_time: 40, int64 (field=3)
/// processes.cpu.system_time: 41, int64 (field=3)
/// processes.create_time: 42, int64 (field=3)
/// processes.open_fd_count: 43, int32 (field=3)
/// processes.state: 44, enum/uint8(U = 0; D = 1;R = 2;S = 3;T = 4;W = 5;X = 6;Z = 7) (field=3)
/// processes.io_stat.read_rate: 45, float64 (field=3)
/// processes.io_stat.write_rate: 46, float64 (field=3)
/// processes.io_stat.read_bytes_rate: 47, float64 (field=3)
/// processes.io_stat.write_bytes_rate: 48, float64 (field=3)
/// processes.container_id: 49, string (field=3)
/// processes.container_key: 50, uint32 (field=3)
/// processes.voluntary_ctx_switches: 51, uint64 (field=3)
/// processes.involuntary_ctx_switches: 52, uint64 (field=3)
/// processes.byte_key: 53, bytes (field=3)
/// processes.container_byte_key: 54, bytes (field=3)
/// processes.ns_pid: 55, int32 (field=3)
/// processes.networks.connection_rate: 56, float64 (field=3)
/// processes.networks.bytes_rate: 57, float64 (field=3)
/// processes.process_context: 58, array(string) (field=3)
/// processes.tags: 59, array(string) (field=3)
/// processes.language: 60, enum/uint8(	LANGUAGE_UNKNOWN = 0; LANGUAGE_JAVA = 1;LANGUAGE_NODE = 2;LANGUAGE_PYTHON = 3;LANGUAGE_RUBY = 4;LANGUAGE_DOTNET = 5;LANGUAGE_GO = 6;LANGUAGE_CPP = 7;LANGUAGE_PHP = 8) (field=3)
/// processes.port_info.tcp: 61, array(int32) (field=3)
/// processes.port_info.udp: 62, array(int32) (field=3)
/// processes.service_discovery.generated_service_name.name: 63, string (field=3)
/// processes.service_discovery.generated_service_name.source: 64, enum/int32 (field=3)
/// processes.service_discovery.dd_service_name.name: 65, string (field=3)
/// processes.service_discovery.dd_service_name.source: 66, enum/int32 (field=3)
/// processes.service_discovery.additional_generated_names.name: 67, array(string) (field=3)
/// processes.service_discovery.additional_generated_names.source: 68, array(enum/uint8) (field=3)
/// processes.service_discovery.tracer_metadata.runtime_id: 69, array(string) (field=3)
/// processes.service_discovery.tracer_metadata.service_name: 70, array(string) (field=3)
/// processes.service_discovery.apm_instrumentation: 71, bool (field=3)
/// processes.injection_state: 72, enum/uint8 (field=3)
/// host.id: 73, int64 (field=4)
/// host.org_id: 74, int32 (field=4)
/// host.name: 75, string (field=4)
/// host.all_tags: 76, array(string) (field=4)
/// host.num_cpus: 77, int32 (field=4)
/// host.total_memory: 78, int64 (field=4)
/// host.tag_index: 79, int32 (field=4)
/// host.tags_modified: 80, int64 (field=4)
/// info.uuid: 81, string (field=5)
/// info.os.name: 82, string (field=5)
/// info.os.platform: 83, string (field=5)
/// info.os.family: 84, string (field=5)
/// info.os.version: 85, string (field=5)
/// info.os.kernel_version: 86, string (field=5)
/// info.cpus.number: 87, array(int32) (field=5)
/// info.cpus.vendor: 88, array(low_cardinality(string)) (field=5)
/// info.cpus.family: 89, array(low_cardinality(string)) (field=5)
/// info.cpus.model: 90, array(low_cardinality(string)) (field=5)
/// info.cpus.physical_id: 91, array(string) (field=5)
/// info.cpus.core_id: 92, array(low_cardinality(string)) (field=5)
/// info.cpus.cores: 93, array(int32) (field=5)
/// info.cpus.mhz: 94, array(int64) (field=5)
/// info.cpus.cache_size: 95, array(int32) (field=5)
/// info.total_memory: 96, int64 (field=5)
/// group_id: 97, int32 (field=6)
/// group_size: 98, int32 (field=7)
/// containers.type: 99, string (field=10)
/// containers.id: 100, string (field=10)
/// containers.cpu_limit: 101, float64 (field=10)
/// containers.memory_limit: 102, uint64 (field=10)
/// containers.state: 103, enum/uint8(unknown = 0; created = 1;restarting = 2;running = 3;paused = 4;exited = 5;dead = 6) (field=10)
/// containers.health: 104, enum/uint8(unknownHealth = 0; starting = 1;healthy = 2;unhealthy = 3) (field=10)
/// containers.created: 105, int64 (field=10)
/// containers.rbps: 106, float64 (field=10)
/// containers.wbps: 107, float64 (field=10)
/// containers.key: 108, uint32 (field=10)
/// containers.net_rcvd_ps: 109, float64 (field=10)
/// containers.net_sent_ps: 110, float64 (field=10)
/// containers.net_rcvd_bps: 111, float64 (field=10)
/// containers.net_sent_bps: 112, float64 (field=10)
/// containers.user_pct: 113, float64 (field=10)
/// containers.system_pct: 114, float64 (field=10)
/// containers.total_pct: 115, float64 (field=10)
/// containers.mem_rss: 116, uint64 (field=10)
/// containers.mem_cache: 117, uint64 (field=10)
/// containers.host.id: 118, int64 (field=10)
/// containers.host.org_id: 119, int32 (field=10)
/// containers.host.name: 120, string (field=10)
/// containers.host.all_tags: 121, array(string) (field=10)
/// containers.host.num_cpus: 122, int32 (field=10)
/// containers.host.total_memory: 123, int64 (field=10)
/// containers.host.tag_index: 124, int32 (field=10)
/// containers.host.tags_modified: 125, int64 (field=10)
/// containers.started: 126, int64 (field=10)
/// containers.byte_key: 127, bytes (field=10)
/// containers.tags: 128, array(string) (field=10)
/// containers.addresses.ip: 129, array(string) (field=10)
/// containers.addresses.port: 130, array(int32) (field=10)
/// containers.addresses.protocol: 131, array(enum/uint8(tcp = 0; udp = 1;)) (field=10)
/// containers.thread_count: 132, uint64 (field=10)
/// containers.thread_limit: 133, uint64 (field=10)
/// containers.mem_usage: 134, uint64 (field=10)
/// containers.cpu_usage_ns: 135, float64 (field=10)
/// containers.mem_accounted: 136, uint64 (field=10)
/// containers.cpu_request: 137, float64 (field=10)
/// containers.memory_request: 138, uint64 (field=10)
/// containers.repo_digest: 139, string (field=10)
/// network_id: 140, string (field=11)
/// container_host_type: 141, enum/int32 (field=12)
/// hint_mask: 142, int32 (field=14)

/// Field indices for better readability
constexpr size_t HOSTNAME = 0;
constexpr size_t PROCESSES_KEY = 1;
constexpr size_t PROCESSES_PID = 2;
constexpr size_t PROCESSES_HOST_ID = 3;
constexpr size_t PROCESSES_HOST_ORG_ID = 4;
constexpr size_t PROCESSES_HOST_NAME = 5;
constexpr size_t PROCESSES_HOST_ALL_TAGS = 6;
constexpr size_t PROCESSES_HOST_NUM_CPUS = 7;
constexpr size_t PROCESSES_HOST_TOTAL_MEMORY = 8;
constexpr size_t PROCESSES_HOST_TAG_INDEX = 9;
constexpr size_t PROCESSES_HOST_TAGS_MODIFIED = 10;
constexpr size_t PROCESSES_COMMAND_ARGS = 11;
constexpr size_t PROCESSES_COMMAND_CWD = 12;
constexpr size_t PROCESSES_COMMAND_ROOT = 13;
constexpr size_t PROCESSES_COMMAND_ON_DISK = 14;
constexpr size_t PROCESSES_COMMAND_PPID = 15;
constexpr size_t PROCESSES_COMMAND_PGROUP = 16;
constexpr size_t PROCESSES_COMMAND_EXE = 17;
constexpr size_t PROCESSES_COMMAND_COMM = 18;
constexpr size_t PROCESSES_USER_NAME = 19;
constexpr size_t PROCESSES_USER_UID = 20;
constexpr size_t PROCESSES_USER_GID = 21;
constexpr size_t PROCESSES_USER_EUID = 22;
constexpr size_t PROCESSES_USER_EGID = 23;
constexpr size_t PROCESSES_USER_SUID = 24;
constexpr size_t PROCESSES_USER_SGID = 25;
constexpr size_t PROCESSES_MEMORY_RSS = 26;
constexpr size_t PROCESSES_MEMORY_VMS = 27;
constexpr size_t PROCESSES_MEMORY_SWAP = 28;
constexpr size_t PROCESSES_MEMORY_SHARED = 29;
constexpr size_t PROCESSES_MEMORY_TEXT = 30;
constexpr size_t PROCESSES_MEMORY_LIB = 31;
constexpr size_t PROCESSES_MEMORY_DATA = 32;
constexpr size_t PROCESSES_MEMORY_DIRTY = 33;
constexpr size_t PROCESSES_CPU_LAST_CPU = 34;
constexpr size_t PROCESSES_CPU_TOTAL_PCT = 35;
constexpr size_t PROCESSES_CPU_USER_PCT = 36;
constexpr size_t PROCESSES_CPU_SYSTEM_PCT = 37;
constexpr size_t PROCESSES_CPU_NUM_THREADS = 38;
constexpr size_t PROCESSES_CPU_NICE = 39;
constexpr size_t PROCESSES_CPU_USER_TIME = 40;
constexpr size_t PROCESSES_CPU_SYSTEM_TIME = 41;
constexpr size_t PROCESSES_CREATE_TIME = 42;
constexpr size_t PROCESSES_OPEN_FD_COUNT = 43;
constexpr size_t PROCESSES_STATE = 44;
constexpr size_t PROCESSES_IO_STAT_READ_RATE = 45;
constexpr size_t PROCESSES_IO_STAT_WRITE_RATE = 46;
constexpr size_t PROCESSES_IO_STAT_READ_BYTES_RATE = 47;
constexpr size_t PROCESSES_IO_STAT_WRITE_BYTES_RATE = 48;
constexpr size_t PROCESSES_CONTAINER_ID = 49;
constexpr size_t PROCESSES_CONTAINER_KEY = 50;
constexpr size_t PROCESSES_VOLUNTARY_CTX_SWITCHES = 51;
constexpr size_t PROCESSES_INVOLUNTARY_CTX_SWITCHES = 52;
constexpr size_t PROCESSES_BYTE_KEY = 53;
constexpr size_t PROCESSES_CONTAINER_BYTE_KEY = 54;
constexpr size_t PROCESSES_NS_PID = 55;
constexpr size_t PROCESSES_NETWORKS_CONNECTION_RATE = 56;
constexpr size_t PROCESSES_NETWORKS_BYTES_RATE = 57;
constexpr size_t PROCESSES_PROCESS_CONTEXT = 58;
constexpr size_t PROCESSES_TAGS = 59;
constexpr size_t PROCESSES_LANGUAGE = 60;
constexpr size_t PROCESSES_PORT_INFO_TCP = 61;
constexpr size_t PROCESSES_PORT_INFO_UDP = 62;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_GENERATED_SERVICE_NAME_NAME = 63;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_GENERATED_SERVICE_NAME_SOURCE = 64;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_DD_SERVICE_NAME_NAME = 65;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_DD_SERVICE_NAME_SOURCE = 66;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_ADDITIONAL_GENERATED_NAMES_NAME = 67;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_ADDITIONAL_GENERATED_NAMES_SOURCE = 68;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_TRACER_METADATA_RUNTIME_ID = 69;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_TRACER_METADATA_SERVICE_NAME = 70;
constexpr size_t PROCESSES_SERVICE_DISCOVERY_APM_INSTRUMENTATION = 71;
constexpr size_t PROCESSES_INJECTION_STATE = 72;
constexpr size_t HOST_ID = 73;
constexpr size_t HOST_ORG_ID = 74;
constexpr size_t HOST_NAME = 75;
constexpr size_t HOST_ALL_TAGS = 76;
constexpr size_t HOST_NUM_CPUS = 77;
constexpr size_t HOST_TOTAL_MEMORY = 78;
constexpr size_t HOST_TAG_INDEX = 79;
constexpr size_t HOST_TAGS_MODIFIED = 80;
constexpr size_t INFO_UUID = 81;
constexpr size_t INFO_OS_NAME = 82;
constexpr size_t INFO_OS_PLATFORM = 83;
constexpr size_t INFO_OS_FAMILY = 84;
constexpr size_t INFO_OS_VERSION = 85;
constexpr size_t INFO_OS_KERNEL_VERSION = 86;
constexpr size_t INFO_CPUS_NUMBER = 87;
constexpr size_t INFO_CPUS_VENDOR = 88;
constexpr size_t INFO_CPUS_FAMILY = 89;
constexpr size_t INFO_CPUS_MODEL = 90;
constexpr size_t INFO_CPUS_PHYSICAL_ID = 91;
constexpr size_t INFO_CPUS_CORE_ID = 92;
constexpr size_t INFO_CPUS_CORES = 93;
constexpr size_t INFO_CPUS_MHZ = 94;
constexpr size_t INFO_CPUS_CACHE_SIZE = 95;
constexpr size_t INFO_TOTAL_MEMORY = 96;
constexpr size_t GROUP_ID = 97;
constexpr size_t GROUP_SIZE = 98;
constexpr size_t CONTAINERS_TYPE = 99;
constexpr size_t CONTAINERS_ID = 100;
constexpr size_t CONTAINERS_CPU_LIMIT = 101;
constexpr size_t CONTAINERS_MEMORY_LIMIT = 102;
constexpr size_t CONTAINERS_STATE = 103;
constexpr size_t CONTAINERS_HEALTH = 104;
constexpr size_t CONTAINERS_CREATED = 105;
constexpr size_t CONTAINERS_RBPS = 106;
constexpr size_t CONTAINERS_WBPS = 107;
constexpr size_t CONTAINERS_KEY = 108;
constexpr size_t CONTAINERS_NET_RCVD_PS = 109;
constexpr size_t CONTAINERS_NET_SENT_PS = 110;
constexpr size_t CONTAINERS_NET_RCVD_BPS = 111;
constexpr size_t CONTAINERS_NET_SENT_BPS = 112;
constexpr size_t CONTAINERS_USER_PCT = 113;
constexpr size_t CONTAINERS_SYSTEM_PCT = 114;
constexpr size_t CONTAINERS_TOTAL_PCT = 115;
constexpr size_t CONTAINERS_MEM_RSS = 116;
constexpr size_t CONTAINERS_MEM_CACHE = 117;
constexpr size_t CONTAINERS_HOST_ID = 118;
constexpr size_t CONTAINERS_HOST_ORG_ID = 119;
constexpr size_t CONTAINERS_HOST_NAME = 120;
constexpr size_t CONTAINERS_HOST_ALL_TAGS = 121;
constexpr size_t CONTAINERS_HOST_NUM_CPUS = 122;
constexpr size_t CONTAINERS_HOST_TOTAL_MEMORY = 123;
constexpr size_t CONTAINERS_HOST_TAG_INDEX = 124;
constexpr size_t CONTAINERS_HOST_TAGS_MODIFIED = 125;
constexpr size_t CONTAINERS_STARTED = 126;
constexpr size_t CONTAINERS_BYTE_KEY = 127;
constexpr size_t CONTAINERS_TAGS = 128;
constexpr size_t CONTAINERS_ADDRESSES_IP = 129;
constexpr size_t CONTAINERS_ADDRESSES_PORT = 130;
constexpr size_t CONTAINERS_ADDRESSES_PROTOCOL = 131;
constexpr size_t CONTAINERS_THREAD_COUNT = 132;
constexpr size_t CONTAINERS_THREAD_LIMIT = 133;
constexpr size_t CONTAINERS_MEM_USAGE = 134;
constexpr size_t CONTAINERS_CPU_USAGE_NS = 135;
constexpr size_t CONTAINERS_MEM_ACCOUNTED = 136;
constexpr size_t CONTAINERS_CPU_REQUEST = 137;
constexpr size_t CONTAINERS_MEMORY_REQUEST = 138;
constexpr size_t CONTAINERS_REPO_DIGEST = 139;
constexpr size_t NETWORK_ID = 140;
constexpr size_t CONTAINER_HOST_TYPE = 141;
constexpr size_t HINT_MASK = 142;

// MessageEncoding represents how messages will be encoded or decoded for
// over-the-wire transfer. Protobuf should be used for server-side messages
// (e.g. from collector <-> server) and JSON should be used for client-side.
enum class MessageEncoding : uint8_t
{
    Protobuf = 0,
    JSON = 1,
    ZstdPB = 2,
    // Unused = 3,
    Zstd1xPB = 4,
    ZstdPBxNoCgo = 5
};

// MessageVersion is the version of the message. It should always be the first
// byte in the encoded version.
enum class MessageVersion : uint8_t
{
    V1 = 1,
    V2 = 2,
    V3 = 3
};

// MessageType is an uint8_t representing the type of message.
enum class MessageType : uint8_t
{
    CollectorProc = 12,
    CollectorConnections = 22,
    ResCollector = 23,
    CollectorRealTime = 27,
    CollectorContainer = 39,
    CollectorContainerRealTime = 40,
    CollectorPod = 41,
    CollectorReplicaSet = 42,
    CollectorDeployment = 43,
    CollectorService = 44,
    CollectorNode = 45,
    CollectorCluster = 46,
    CollectorJob = 47,
    CollectorCronJob = 48,
    CollectorDaemonSet = 49,
    CollectorStatefulSet = 50,
    CollectorPersistentVolume = 51,
    CollectorPersistentVolumeClaim = 52,
    CollectorProcDiscovery = 53,
    CollectorRole = 54,
    CollectorRoleBinding = 55,
    CollectorClusterRole = 56,
    CollectorClusterRoleBinding = 57,
    CollectorServiceAccount = 58,
    CollectorIngress = 59,
    CollectorProcEvent = 60,
    CollectorNamespace = 61,
    CollectorManifest = 80,
    CollectorManifestCRD = 81,
    CollectorManifestCR = 82,
    CollectorVerticalPodAutoscaler = 83,
    CollectorHorizontalPodAutoscaler = 84,
    CollectorNetworkPolicy = 85,
    CollectorLimitRange = 86,
    CollectorStorageClass = 87,
    CollectorPodDisruptionBudget = 88,
    CollectorECSTask = 200
};

// MessageHeader is attached to all messages at the head of the message.
struct MessageHeader
{
    MessageVersion Version;
    MessageEncoding Encoding;
    MessageType Type;
    uint8_t SubscriptionID; // Unused in Agent
    int32_t OrgID; // Unused in Agent
    int64_t Timestamp;
};
using MessageHeaderPtr = std::shared_ptr<MessageHeader>;

template <typename T>
T readEnum(DB::ReadBuffer & rb)
{
    static_assert(sizeof(T) == 1, "Shall use this for one byte enum class");

    std::underlying_type_t<T> v = 0;
    DB::readIntBinary(v, rb);
    return static_cast<T>(v);
}

inline MessageHeaderPtr readHeader(DB::ReadBuffer & rb)
{
    auto header = std::make_shared<MessageHeader>();

    header->Version = readEnum<MessageVersion>(rb);
    header->Encoding = readEnum<MessageEncoding>(rb);
    header->Type = readEnum<MessageType>(rb);
    DB::readIntBinary(header->SubscriptionID, rb);
    header->OrgID = 0;
    header->Timestamp = 0;

    switch (header->Version)
    {
        case MessageVersion::V1:
            break;
        case MessageVersion::V2:
            readIntBinary(header->OrgID, rb);
            break;
        case MessageVersion::V3:
            readIntBinary(header->OrgID, rb);
            readIntBinary(header->Timestamp, rb);
            break;
    }

    return header;
}

inline void writeHeaderV3(const MessageHeader & header, DB::WriteBuffer & wb)
{
    writeIntBinary(std::to_underlying(header.Version), wb);
    writeIntBinary(std::to_underlying(header.Encoding), wb);
    writeIntBinary(std::to_underlying(header.Type), wb);
    writeIntBinary(header.SubscriptionID, wb);
    writeIntBinary(header.OrgID, wb);
    writeIntBinary(header.Timestamp, wb);
}

inline Block getCollectorProcForContainer(
    const datadog::process_agent::CollectorProc & proc, const Block & header, const std::vector<int> & column_positions)
{
    if (column_positions.empty())
        return {};

    Block result = header.cloneEmpty();
    auto result_columns = result.mutateColumns();

    // Extract data from CollectorProc
    const auto & hostname = proc.hostname();
    const auto & network_id = proc.networkid();
    const auto & group_id = proc.groupid();
    const auto & group_size = proc.groupsize();
    const auto & host = proc.host();
    const auto & info = proc.info();
    const auto & containers = proc.containers();
    const auto & container_host_type = proc.containerhosttype();
    const auto & hint_mask = proc.hintmask();

    // Process each container in the CollectorProc
    for (const auto & container : proc.containers())
    {
        // Map each field according to column_positions (all 143 fields)
        for (size_t col_idx = 0; col_idx < column_positions.size(); ++col_idx)
        {
            if (int pos = column_positions[col_idx]; pos >= 0 && pos < static_cast<int>(result_columns.size()))
            {
                // Map fields based on the 143-field mapping structure
                switch (col_idx)
                {
                    // Field 0: hostname
                    case HOSTNAME:
                        result_columns[pos]->insert(hostname);
                        break;

                    // Fields 1-72: processes.* (all process fields)

                    // Fields 73-80: host.* (CollectorProc level host)
                    case HOST_ID:
                        result_columns[pos]->insert(host.id());
                        break;
                    case HOST_ORG_ID:
                        result_columns[pos]->insert(host.orgid());
                        break;
                    case HOST_NAME:
                        result_columns[pos]->insert(host.name());
                        break;
                    case HOST_ALL_TAGS:
                    {
                        Array tags_array;
                        for (const auto & tag : host.alltags())
                            tags_array.push_back(tag);
                        result_columns[pos]->insert(tags_array);
                        break;
                    }
                    case HOST_NUM_CPUS:
                        result_columns[pos]->insert(host.numcpus());
                        break;
                    case HOST_TOTAL_MEMORY:
                        result_columns[pos]->insert(host.totalmemory());
                        break;
                    case HOST_TAG_INDEX:
                        result_columns[pos]->insert(host.tagindex());
                        break;
                    case HOST_TAGS_MODIFIED:
                        result_columns[pos]->insert(host.tagsmodified());
                        break;

                    // Fields 81-98: info.* (SystemInfo)
                    case INFO_UUID:
                        result_columns[pos]->insert(info.uuid());
                        break;
                    case INFO_OS_NAME:
                        result_columns[pos]->insert(info.os().name());
                        break;
                    case INFO_OS_PLATFORM:
                        result_columns[pos]->insert(info.os().platform());
                        break;
                    case INFO_OS_FAMILY:
                        result_columns[pos]->insert(info.os().family());
                        break;
                    case INFO_OS_VERSION:
                        result_columns[pos]->insert(info.os().version());
                        break;
                    case INFO_OS_KERNEL_VERSION:
                        result_columns[pos]->insert(info.os().kernelversion());
                        break;
                    case INFO_CPUS_NUMBER:
                    {
                        Array numbers;
                        for (const auto & cpu : info.cpus())
                            numbers.push_back(cpu.number());
                        result_columns[pos]->insert(numbers);
                        break;
                    }
                    case INFO_CPUS_VENDOR:
                    {
                        Array vendors;
                        for (const auto & cpu : info.cpus())
                            vendors.push_back(cpu.vendor());
                        result_columns[pos]->insert(vendors);
                        break;
                    }
                    case INFO_CPUS_FAMILY:
                    {
                        Array families;
                        for (const auto & cpu : info.cpus())
                            families.push_back(cpu.family());
                        result_columns[pos]->insert(families);
                        break;
                    }
                    case INFO_CPUS_MODEL:
                    {
                        Array models;
                        for (const auto & cpu : info.cpus())
                            models.push_back(cpu.model());
                        result_columns[pos]->insert(models);
                        break;
                    }
                    case INFO_CPUS_PHYSICAL_ID:
                    {
                        Array physical_ids;
                        for (const auto & cpu : info.cpus())
                            physical_ids.push_back(cpu.physicalid());
                        result_columns[pos]->insert(physical_ids);
                        break;
                    }
                    case INFO_CPUS_CORE_ID:
                    {
                        Array core_ids;
                        for (const auto & cpu : info.cpus())
                            core_ids.push_back(cpu.coreid());
                        result_columns[pos]->insert(core_ids);
                        break;
                    }
                    case INFO_CPUS_CORES:
                    {
                        Array cores;
                        for (const auto & cpu : info.cpus())
                            cores.push_back(cpu.cores());
                        result_columns[pos]->insert(cores);
                        break;
                    }
                    case INFO_CPUS_MHZ:
                    {
                        Array mhz;
                        for (const auto & cpu : info.cpus())
                            mhz.push_back(cpu.mhz());
                        result_columns[pos]->insert(mhz);
                        break;
                    }
                    case INFO_CPUS_CACHE_SIZE:
                    {
                        Array cache_sizes;
                        for (const auto & cpu : info.cpus())
                            cache_sizes.push_back(cpu.cachesize());
                        result_columns[pos]->insert(cache_sizes);
                        break;
                    }
                    case INFO_TOTAL_MEMORY:
                        result_columns[pos]->insert(info.totalmemory());
                        break;

                    // Fields 97-98: group fields
                    case GROUP_ID:
                        result_columns[pos]->insert(group_id);
                        break;
                    case GROUP_SIZE:
                        result_columns[pos]->insert(group_size);
                        break;

                    // Fields 99-139: containers.* (handle first container if exists)
                    case CONTAINERS_TYPE:
                        result_columns[pos]->insert(container.type());
                        break;
                    case CONTAINERS_ID:
                        result_columns[pos]->insert(container.id());
                        break;
                    case CONTAINERS_CPU_LIMIT:
                        result_columns[pos]->insert(container.cpulimit());
                        break;
                    case CONTAINERS_MEMORY_LIMIT:
                        result_columns[pos]->insert(container.memorylimit());
                        break;
                    case CONTAINERS_STATE:
                        result_columns[pos]->insert(container.state());
                        break;
                    case CONTAINERS_HEALTH:
                        result_columns[pos]->insert(container.health());
                        break;
                    case CONTAINERS_CREATED:
                        result_columns[pos]->insert(container.created());
                        break;
                    case CONTAINERS_RBPS:
                        result_columns[pos]->insert(container.rbps());
                        break;
                    case CONTAINERS_WBPS:
                        result_columns[pos]->insert(container.wbps());
                        break;
                    case CONTAINERS_KEY:
                        result_columns[pos]->insert(container.key());
                        break;
                    case CONTAINERS_NET_RCVD_PS:
                        result_columns[pos]->insert(container.netrcvdps());
                        break;
                    case CONTAINERS_NET_SENT_PS:
                        result_columns[pos]->insert(container.netsentps());
                        break;
                    case CONTAINERS_NET_RCVD_BPS:
                        result_columns[pos]->insert(container.netrcvdbps());
                        break;
                    case CONTAINERS_NET_SENT_BPS:
                        result_columns[pos]->insert(container.netsentbps());
                        break;
                    case CONTAINERS_USER_PCT:
                        result_columns[pos]->insert(container.userpct());
                        break;
                    case CONTAINERS_SYSTEM_PCT:
                        result_columns[pos]->insert(container.systempct());
                        break;
                    case CONTAINERS_TOTAL_PCT:
                        result_columns[pos]->insert(container.totalpct());
                        break;
                    case CONTAINERS_MEM_RSS:
                        result_columns[pos]->insert(container.memrss());
                        break;
                    case CONTAINERS_MEM_CACHE:
                        result_columns[pos]->insert(container.memcache());
                        break;
                    case CONTAINERS_HOST_ID:
                        result_columns[pos]->insert(container.host().id());
                        break;
                    case CONTAINERS_HOST_ORG_ID:
                        result_columns[pos]->insert(container.host().orgid());
                        break;
                    case CONTAINERS_HOST_NAME:
                        result_columns[pos]->insert(container.host().name());
                        break;
                    case CONTAINERS_HOST_ALL_TAGS:
                    {
                        Array tags_array;
                        if (containers.size() > 0)
                        {
                            for (const auto & tag : container.host().alltags())
                                tags_array.push_back(tag);
                        }
                        result_columns[pos]->insert(tags_array);
                        break;
                    }
                    case CONTAINERS_HOST_NUM_CPUS:
                        result_columns[pos]->insert(container.host().numcpus());
                        break;
                    case CONTAINERS_HOST_TOTAL_MEMORY:
                        result_columns[pos]->insert(container.host().totalmemory());
                        break;
                    case CONTAINERS_HOST_TAG_INDEX:
                        result_columns[pos]->insert(container.host().tagindex());
                        break;
                    case CONTAINERS_HOST_TAGS_MODIFIED:
                        result_columns[pos]->insert(container.host().tagsmodified());
                        break;
                    case CONTAINERS_STARTED:
                        result_columns[pos]->insert(container.started());
                        break;
                    case CONTAINERS_BYTE_KEY:
                        result_columns[pos]->insert(container.bytekey());
                        break;
                    case CONTAINERS_TAGS:
                    {
                        Array tags_array;
                        for (const auto & tag : container.tags())
                            tags_array.push_back(tag);
                        result_columns[pos]->insert(tags_array);
                        break;
                    }
                    case CONTAINERS_ADDRESSES_IP:
                    {
                        Array ips;
                        for (const auto & addr : container.addresses())
                            ips.push_back(addr.ip());
                        result_columns[pos]->insert(ips);
                        break;
                    }
                    case CONTAINERS_ADDRESSES_PORT:
                    {
                        Array ports;
                        for (const auto & addr : container.addresses())
                            ports.push_back(addr.port());
                        result_columns[pos]->insert(ports);
                        break;
                    }
                    case CONTAINERS_ADDRESSES_PROTOCOL:
                    {
                        Array protocols;
                        for (const auto & addr : container.addresses())
                            protocols.push_back(addr.protocol());
                        result_columns[pos]->insert(protocols);
                        break;
                    }
                    case CONTAINERS_THREAD_COUNT:
                        result_columns[pos]->insert(container.threadcount());
                        break;
                    case CONTAINERS_THREAD_LIMIT:
                        result_columns[pos]->insert(container.threadlimit());
                        break;
                    case CONTAINERS_MEM_USAGE:
                        result_columns[pos]->insert(container.memusage());
                        break;
                    case CONTAINERS_CPU_USAGE_NS:
                        result_columns[pos]->insert(container.cpuusagens());
                        break;
                    case CONTAINERS_MEM_ACCOUNTED:
                        result_columns[pos]->insert(container.memaccounted());
                        break;
                    case CONTAINERS_CPU_REQUEST:
                        result_columns[pos]->insert(container.cpurequest());
                        break;
                    case CONTAINERS_MEMORY_REQUEST:
                        result_columns[pos]->insert(container.memoryrequest());
                        break;
                    case CONTAINERS_REPO_DIGEST:
                        result_columns[pos]->insert(container.repodigest());
                        break;

                    // Fields 140-142: final CollectorProc fields
                    case NETWORK_ID:
                        result_columns[pos]->insert(network_id);
                        break;
                    case CONTAINER_HOST_TYPE:
                        result_columns[pos]->insert(container_host_type);
                        break;
                    case HINT_MASK:
                        result_columns[pos]->insert(hint_mask);
                        break;

                    default:
                        result_columns[pos]->insertDefault();
                        break;
                }
            }
        }
    }

    result.setColumns(std::move(result_columns));
    return result;
}

inline Block getCollectorProcForProcess(
    const datadog::process_agent::CollectorProc & proc, const Block & header, const std::vector<int> & column_positions)
{
    if (column_positions.empty())
        return {};

    Block result = header.cloneEmpty();
    auto result_columns = result.mutateColumns();

    // Extract data from CollectorProc
    const auto & hostname = proc.hostname();
    const auto & network_id = proc.networkid();
    const auto & group_id = proc.groupid();
    const auto & group_size = proc.groupsize();
    const auto & host = proc.host();
    const auto & info = proc.info();
    const auto & container_host_type = proc.containerhosttype();
    const auto & hint_mask = proc.hintmask();

    // Process each process in the CollectorProc
    for (const auto & process : proc.processes())
    {
        // Map each field according to column_positions (all 143 fields)
        for (size_t col_idx = 0; col_idx < column_positions.size(); ++col_idx)
        {
            if (int pos = column_positions[col_idx]; pos >= 0 && pos < static_cast<int>(result_columns.size()))
            {
                // Map fields based on the 143-field mapping structure
                switch (col_idx)
                {
                    // Field 0: hostname
                    case HOSTNAME:
                        result_columns[pos]->insert(hostname);
                        break;

                    // Fields 1-72: processes.* (all process fields)
                    case PROCESSES_KEY:
                        result_columns[pos]->insert(process.key());
                        break;
                    case PROCESSES_PID:
                        result_columns[pos]->insert(process.pid());
                        break;
                    case PROCESSES_HOST_ID:
                        result_columns[pos]->insert(process.host().id());
                        break;
                    case PROCESSES_HOST_ORG_ID:
                        result_columns[pos]->insert(process.host().orgid());
                        break;
                    case PROCESSES_HOST_NAME:
                        result_columns[pos]->insert(process.host().name());
                        break;
                    case PROCESSES_HOST_ALL_TAGS:
                    {
                        Array tags_array;
                        for (const auto & tag : process.host().alltags())
                            tags_array.push_back(tag);
                        result_columns[pos]->insert(tags_array);
                        break;
                    }
                    case PROCESSES_HOST_NUM_CPUS:
                        result_columns[pos]->insert(process.host().numcpus());
                        break;
                    case PROCESSES_HOST_TOTAL_MEMORY:
                        result_columns[pos]->insert(process.host().totalmemory());
                        break;
                    case PROCESSES_HOST_TAG_INDEX:
                        result_columns[pos]->insert(process.host().tagindex());
                        break;
                    case PROCESSES_HOST_TAGS_MODIFIED:
                        result_columns[pos]->insert(process.host().tagsmodified());
                        break;
                    case PROCESSES_COMMAND_ARGS:
                    {
                        Array args_array;
                        for (const auto & arg : process.command().args())
                            args_array.push_back(arg);
                        result_columns[pos]->insert(args_array);
                        break;
                    }
                    case PROCESSES_COMMAND_CWD:
                        result_columns[pos]->insert(process.command().cwd());
                        break;
                    case PROCESSES_COMMAND_ROOT:
                        result_columns[pos]->insert(process.command().root());
                        break;
                    case PROCESSES_COMMAND_ON_DISK:
                        result_columns[pos]->insert(process.command().ondisk());
                        break;
                    case PROCESSES_COMMAND_PPID:
                        result_columns[pos]->insert(process.command().ppid());
                        break;
                    case PROCESSES_COMMAND_PGROUP:
                        result_columns[pos]->insert(process.command().pgroup());
                        break;
                    case PROCESSES_COMMAND_EXE:
                        result_columns[pos]->insert(process.command().exe());
                        break;
                    case PROCESSES_COMMAND_COMM:
                        result_columns[pos]->insert(process.command().comm());
                        break;
                    case PROCESSES_USER_NAME:
                        result_columns[pos]->insert(process.user().name());
                        break;
                    case PROCESSES_USER_UID:
                        result_columns[pos]->insert(process.user().uid());
                        break;
                    case PROCESSES_USER_GID:
                        result_columns[pos]->insert(process.user().gid());
                        break;
                    case PROCESSES_USER_EUID:
                        result_columns[pos]->insert(process.user().euid());
                        break;
                    case PROCESSES_USER_EGID:
                        result_columns[pos]->insert(process.user().egid());
                        break;
                    case PROCESSES_USER_SUID:
                        result_columns[pos]->insert(process.user().suid());
                        break;
                    case PROCESSES_USER_SGID:
                        result_columns[pos]->insert(process.user().sgid());
                        break;
                    case PROCESSES_MEMORY_RSS:
                        result_columns[pos]->insert(process.memory().rss());
                        break;
                    case PROCESSES_MEMORY_VMS:
                        result_columns[pos]->insert(process.memory().vms());
                        break;
                    case PROCESSES_MEMORY_SWAP:
                        result_columns[pos]->insert(process.memory().swap());
                        break;
                    case PROCESSES_MEMORY_SHARED:
                        result_columns[pos]->insert(process.memory().shared());
                        break;
                    case PROCESSES_MEMORY_TEXT:
                        result_columns[pos]->insert(process.memory().text());
                        break;
                    case PROCESSES_MEMORY_LIB:
                        result_columns[pos]->insert(process.memory().lib());
                        break;
                    case PROCESSES_MEMORY_DATA:
                        result_columns[pos]->insert(process.memory().data());
                        break;
                    case PROCESSES_MEMORY_DIRTY:
                        result_columns[pos]->insert(process.memory().dirty());
                        break;
                    case PROCESSES_CPU_LAST_CPU:
                        result_columns[pos]->insert(process.cpu().lastcpu());
                        break;
                    case PROCESSES_CPU_TOTAL_PCT:
                        result_columns[pos]->insert(process.cpu().totalpct());
                        break;
                    case PROCESSES_CPU_USER_PCT:
                        result_columns[pos]->insert(process.cpu().userpct());
                        break;
                    case PROCESSES_CPU_SYSTEM_PCT:
                        result_columns[pos]->insert(process.cpu().systempct());
                        break;
                    case PROCESSES_CPU_NUM_THREADS:
                        result_columns[pos]->insert(process.cpu().numthreads());
                        break;
                    case PROCESSES_CPU_NICE:
                        result_columns[pos]->insert(process.cpu().nice());
                        break;
                    case PROCESSES_CPU_USER_TIME:
                        result_columns[pos]->insert(process.cpu().usertime());
                        break;
                    case PROCESSES_CPU_SYSTEM_TIME:
                        result_columns[pos]->insert(process.cpu().systemtime());
                        break;
                    case PROCESSES_CREATE_TIME:
                        result_columns[pos]->insert(process.createtime());
                        break;
                    case PROCESSES_OPEN_FD_COUNT:
                        result_columns[pos]->insert(process.openfdcount());
                        break;
                    case PROCESSES_STATE:
                        result_columns[pos]->insert(process.state());
                        break;
                    case PROCESSES_IO_STAT_READ_RATE:
                        result_columns[pos]->insert(process.iostat().readrate());
                        break;
                    case PROCESSES_IO_STAT_WRITE_RATE:
                        result_columns[pos]->insert(process.iostat().writerate());
                        break;
                    case PROCESSES_IO_STAT_READ_BYTES_RATE:
                        result_columns[pos]->insert(process.iostat().readbytesrate());
                        break;
                    case PROCESSES_IO_STAT_WRITE_BYTES_RATE:
                        result_columns[pos]->insert(process.iostat().writebytesrate());
                        break;
                    case PROCESSES_CONTAINER_ID:
                        result_columns[pos]->insert(process.containerid());
                        break;
                    case PROCESSES_CONTAINER_KEY:
                        result_columns[pos]->insert(process.containerkey());
                        break;
                    case PROCESSES_VOLUNTARY_CTX_SWITCHES:
                        result_columns[pos]->insert(process.voluntaryctxswitches());
                        break;
                    case PROCESSES_INVOLUNTARY_CTX_SWITCHES:
                        result_columns[pos]->insert(process.involuntaryctxswitches());
                        break;
                    case PROCESSES_BYTE_KEY:
                        result_columns[pos]->insert(process.bytekey());
                        break;
                    case PROCESSES_CONTAINER_BYTE_KEY:
                        result_columns[pos]->insert(process.containerbytekey());
                        break;
                    case PROCESSES_NS_PID:
                        result_columns[pos]->insert(process.nspid());
                        break;
                    case PROCESSES_NETWORKS_CONNECTION_RATE:
                        result_columns[pos]->insert(process.networks().connectionrate());
                        break;
                    case PROCESSES_NETWORKS_BYTES_RATE:
                        result_columns[pos]->insert(process.networks().bytesrate());
                        break;
                    case PROCESSES_PROCESS_CONTEXT:
                    {
                        Array context_array;
                        for (const auto & ctx : process.processcontext())
                            context_array.push_back(ctx);
                        result_columns[pos]->insert(context_array);
                        break;
                    }
                    case PROCESSES_TAGS:
                    {
                        Array tags_array;
                        for (const auto & tag : process.tags())
                            tags_array.push_back(tag);
                        result_columns[pos]->insert(tags_array);
                        break;
                    }
                    case PROCESSES_LANGUAGE:
                        result_columns[pos]->insert(process.language());
                        break;
                    case PROCESSES_PORT_INFO_TCP:
                    {
                        Array tcp_array;
                        for (const auto & port : process.portinfo().tcp())
                            tcp_array.push_back(port);
                        result_columns[pos]->insert(tcp_array);
                        break;
                    }
                    case PROCESSES_PORT_INFO_UDP:
                    {
                        Array udp_array;
                        for (const auto & port : process.portinfo().udp())
                            udp_array.push_back(port);
                        result_columns[pos]->insert(udp_array);
                        break;
                    }
                    case PROCESSES_SERVICE_DISCOVERY_GENERATED_SERVICE_NAME_NAME:
                        result_columns[pos]->insert(process.servicediscovery().generatedservicename().name());
                        break;
                    case PROCESSES_SERVICE_DISCOVERY_GENERATED_SERVICE_NAME_SOURCE:
                        result_columns[pos]->insert(process.servicediscovery().generatedservicename().source());
                        break;
                    case PROCESSES_SERVICE_DISCOVERY_DD_SERVICE_NAME_NAME:
                        result_columns[pos]->insert(process.servicediscovery().ddservicename().name());
                        break;
                    case PROCESSES_SERVICE_DISCOVERY_DD_SERVICE_NAME_SOURCE:
                        result_columns[pos]->insert(process.servicediscovery().ddservicename().source());
                        break;
                    case PROCESSES_SERVICE_DISCOVERY_ADDITIONAL_GENERATED_NAMES_NAME:
                    {
                        Array names_array;
                        for (const auto & name : process.servicediscovery().additionalgeneratednames())
                            names_array.push_back(name.name());
                        result_columns[pos]->insert(names_array);
                        break;
                    }
                    case PROCESSES_SERVICE_DISCOVERY_ADDITIONAL_GENERATED_NAMES_SOURCE:
                    {
                        Array sources_array;
                        for (const auto & name : process.servicediscovery().additionalgeneratednames())
                            sources_array.push_back(name.source());
                        result_columns[pos]->insert(sources_array);
                        break;
                    }
                    case PROCESSES_SERVICE_DISCOVERY_TRACER_METADATA_RUNTIME_ID:
                    {
                        Array runtime_ids;
                        for (const auto & metadata : process.servicediscovery().tracermetadata())
                            runtime_ids.push_back(metadata.runtimeid());
                        result_columns[pos]->insert(runtime_ids);
                        break;
                    }
                    case PROCESSES_SERVICE_DISCOVERY_TRACER_METADATA_SERVICE_NAME:
                    {
                        Array service_names;
                        for (const auto & metadata : process.servicediscovery().tracermetadata())
                            service_names.push_back(metadata.servicename());
                        result_columns[pos]->insert(service_names);
                        break;
                    }
                    case PROCESSES_SERVICE_DISCOVERY_APM_INSTRUMENTATION:
                        result_columns[pos]->insert(process.servicediscovery().apminstrumentation());
                        break;
                    case PROCESSES_INJECTION_STATE:
                        result_columns[pos]->insert(process.injectionstate());
                        break;

                    // Fields 73-80: host.* (CollectorProc level host)
                    case HOST_ID:
                        result_columns[pos]->insert(host.id());
                        break;
                    case HOST_ORG_ID:
                        result_columns[pos]->insert(host.orgid());
                        break;
                    case HOST_NAME:
                        result_columns[pos]->insert(host.name());
                        break;
                    case HOST_ALL_TAGS:
                    {
                        Array tags_array;
                        for (const auto & tag : host.alltags())
                            tags_array.push_back(tag);
                        result_columns[pos]->insert(tags_array);
                        break;
                    }
                    case HOST_NUM_CPUS:
                        result_columns[pos]->insert(host.numcpus());
                        break;
                    case HOST_TOTAL_MEMORY:
                        result_columns[pos]->insert(host.totalmemory());
                        break;
                    case HOST_TAG_INDEX:
                        result_columns[pos]->insert(host.tagindex());
                        break;
                    case HOST_TAGS_MODIFIED:
                        result_columns[pos]->insert(host.tagsmodified());
                        break;

                    // Fields 81-98: info.* (SystemInfo)
                    case INFO_UUID:
                        result_columns[pos]->insert(info.uuid());
                        break;
                    case INFO_OS_NAME:
                        result_columns[pos]->insert(info.os().name());
                        break;
                    case INFO_OS_PLATFORM:
                        result_columns[pos]->insert(info.os().platform());
                        break;
                    case INFO_OS_FAMILY:
                        result_columns[pos]->insert(info.os().family());
                        break;
                    case INFO_OS_VERSION:
                        result_columns[pos]->insert(info.os().version());
                        break;
                    case INFO_OS_KERNEL_VERSION:
                        result_columns[pos]->insert(info.os().kernelversion());
                        break;
                    case INFO_CPUS_NUMBER:
                    {
                        Array numbers;
                        for (const auto & cpu : info.cpus())
                            numbers.push_back(cpu.number());
                        result_columns[pos]->insert(numbers);
                        break;
                    }
                    case INFO_CPUS_VENDOR:
                    {
                        Array vendors;
                        for (const auto & cpu : info.cpus())
                            vendors.push_back(cpu.vendor());
                        result_columns[pos]->insert(vendors);
                        break;
                    }
                    case INFO_CPUS_FAMILY:
                    {
                        Array families;
                        for (const auto & cpu : info.cpus())
                            families.push_back(cpu.family());
                        result_columns[pos]->insert(families);
                        break;
                    }
                    case INFO_CPUS_MODEL:
                    {
                        Array models;
                        for (const auto & cpu : info.cpus())
                            models.push_back(cpu.model());
                        result_columns[pos]->insert(models);
                        break;
                    }
                    case INFO_CPUS_PHYSICAL_ID:
                    {
                        Array physical_ids;
                        for (const auto & cpu : info.cpus())
                            physical_ids.push_back(cpu.physicalid());
                        result_columns[pos]->insert(physical_ids);
                        break;
                    }
                    case INFO_CPUS_CORE_ID:
                    {
                        Array core_ids;
                        for (const auto & cpu : info.cpus())
                            core_ids.push_back(cpu.coreid());
                        result_columns[pos]->insert(core_ids);
                        break;
                    }
                    case INFO_CPUS_CORES:
                    {
                        Array cores;
                        for (const auto & cpu : info.cpus())
                            cores.push_back(cpu.cores());
                        result_columns[pos]->insert(cores);
                        break;
                    }
                    case INFO_CPUS_MHZ:
                    {
                        Array mhz;
                        for (const auto & cpu : info.cpus())
                            mhz.push_back(cpu.mhz());
                        result_columns[pos]->insert(mhz);
                        break;
                    }
                    case INFO_CPUS_CACHE_SIZE:
                    {
                        Array cache_sizes;
                        for (const auto & cpu : info.cpus())
                            cache_sizes.push_back(cpu.cachesize());
                        result_columns[pos]->insert(cache_sizes);
                        break;
                    }
                    case INFO_TOTAL_MEMORY:
                        result_columns[pos]->insert(info.totalmemory());
                        break;

                    // Fields 97-98: group fields
                    case GROUP_ID:
                        result_columns[pos]->insert(group_id);
                        break;
                    case GROUP_SIZE:
                        result_columns[pos]->insert(group_size);
                        break;

                    // Fields 99-139: containers.* (handle first container if exists)

                    // Fields 140-142: final CollectorProc fields
                    case NETWORK_ID:
                        result_columns[pos]->insert(network_id);
                        break;
                    case CONTAINER_HOST_TYPE:
                        result_columns[pos]->insert(container_host_type);
                        break;
                    case HINT_MASK:
                        result_columns[pos]->insert(hint_mask);
                        break;

                    default:
                        result_columns[pos]->insertDefault();
                        break;
                }
            }
        }
    }

    result.setColumns(std::move(result_columns));
    return result;
}

inline Block getCollectorRealTimeForContainer(
    const datadog::process_agent::CollectorRealTime & rt, const Block & header, const std::vector<int> & column_positions)
{
    if (column_positions.empty())
        return {};

    Block result = header.cloneEmpty();
    auto result_columns = result.mutateColumns();

    // Extract data from CollectorProc
    const auto & hostname = rt.hostname();
    const auto & host_id = rt.hostid();
    const auto & org_id = rt.orgid();
    const auto & num_cpus = rt.numcpus();
    const auto & total_memory = rt.totalmemory();
    const auto & group_id = rt.groupid();
    const auto & group_size = rt.groupsize();
    const auto & container_host_type = rt.containerhosttype();

    // Process each container in the CollectorProc
    for (const auto & container : rt.containerstats())
    {
        // Map each field according to column_positions (all 143 fields)
        for (size_t col_idx = 0; col_idx < column_positions.size(); ++col_idx)
        {
            if (int pos = column_positions[col_idx]; pos >= 0 && pos < static_cast<int>(result_columns.size()))
            {
                // Map fields based on the 143-field mapping structure
                switch (col_idx)
                {
                    // Field 0: hostname
                    case HOSTNAME:
                        result_columns[pos]->insert(hostname);
                        break;

                    // Fields 1-72: processes.* (all process fields)

                    // Fields 73-80: host.* (CollectorProc level host)
                    case HOST_ID:
                        result_columns[pos]->insert(host_id);
                        break;
                    case HOST_ORG_ID:
                        result_columns[pos]->insert(org_id);
                        break;
                    case HOST_NUM_CPUS:
                        result_columns[pos]->insert(num_cpus);
                        break;
                    case HOST_TOTAL_MEMORY:
                        result_columns[pos]->insert(total_memory);
                        break;

                    // Fields 97-98: group fields
                    case GROUP_ID:
                        result_columns[pos]->insert(group_id);
                        break;
                    case GROUP_SIZE:
                        result_columns[pos]->insert(group_size);
                        break;

                    // Fields 99-139: containers.* (handle first container if exists)
                    case CONTAINERS_ID:
                        result_columns[pos]->insert(container.id());
                        break;
                    case CONTAINERS_CPU_LIMIT:
                        result_columns[pos]->insert(container.cpulimit());
                        break;
                    case CONTAINERS_MEMORY_LIMIT:
                        result_columns[pos]->insert(container.memlimit());
                        break;
                    case CONTAINERS_STATE:
                        result_columns[pos]->insert(container.state());
                        break;
                    case CONTAINERS_HEALTH:
                        result_columns[pos]->insert(container.health());
                        break;
                    case CONTAINERS_RBPS:
                        result_columns[pos]->insert(container.rbps());
                        break;
                    case CONTAINERS_WBPS:
                        result_columns[pos]->insert(container.wbps());
                        break;
                    case CONTAINERS_KEY:
                        result_columns[pos]->insert(container.key());
                        break;
                    case CONTAINERS_NET_RCVD_PS:
                        result_columns[pos]->insert(container.netrcvdps());
                        break;
                    case CONTAINERS_NET_SENT_PS:
                        result_columns[pos]->insert(container.netsentps());
                        break;
                    case CONTAINERS_NET_RCVD_BPS:
                        result_columns[pos]->insert(container.netrcvdbps());
                        break;
                    case CONTAINERS_NET_SENT_BPS:
                        result_columns[pos]->insert(container.netsentbps());
                        break;
                    case CONTAINERS_USER_PCT:
                        result_columns[pos]->insert(container.userpct());
                        break;
                    case CONTAINERS_SYSTEM_PCT:
                        result_columns[pos]->insert(container.systempct());
                        break;
                    case CONTAINERS_TOTAL_PCT:
                        result_columns[pos]->insert(container.totalpct());
                        break;
                    case CONTAINERS_MEM_RSS:
                        result_columns[pos]->insert(container.memrss());
                        break;
                    case CONTAINERS_MEM_CACHE:
                        result_columns[pos]->insert(container.memcache());
                        break;
                    case CONTAINERS_STARTED:
                        result_columns[pos]->insert(container.started());
                        break;
                    case CONTAINERS_BYTE_KEY:
                        result_columns[pos]->insert(container.bytekey());
                        break;
                    case CONTAINERS_THREAD_COUNT:
                        result_columns[pos]->insert(container.threadcount());
                        break;
                    case CONTAINERS_THREAD_LIMIT:
                        result_columns[pos]->insert(container.threadlimit());
                        break;
                    case CONTAINERS_MEM_USAGE:
                        result_columns[pos]->insert(container.memusage());
                        break;
                    case CONTAINERS_CPU_USAGE_NS:
                        result_columns[pos]->insert(container.cpuusagens());
                        break;
                    case CONTAINERS_MEM_ACCOUNTED:
                        result_columns[pos]->insert(container.memaccounted());
                        break;
                    case CONTAINERS_CPU_REQUEST:
                        result_columns[pos]->insert(container.cpurequest());
                        break;
                    case CONTAINERS_MEMORY_REQUEST:
                        result_columns[pos]->insert(container.memoryrequest());
                        break;

                    // Fields 140-142: final fields
                    case CONTAINER_HOST_TYPE:
                        result_columns[pos]->insert(container_host_type);
                        break;

                    default:
                        result_columns[pos]->insertDefault();
                        break;
                }
            }
        }
    }

    result.setColumns(std::move(result_columns));
    return result;
}

inline Block getCollectorRealTimeForProcess(
    const datadog::process_agent::CollectorRealTime & rt, const Block & header, const std::vector<int> & column_positions)
{
    if (column_positions.empty())
        return {};

    Block result = header.cloneEmpty();
    auto result_columns = result.mutateColumns();

    // Extract data from CollectorRealTime, mapping 'ProcessState' to 'Process' model and add default value for the missing field
    const auto & hostname = rt.hostname();
    const auto & group_id = rt.groupid();
    const auto & group_size = rt.groupsize();
    const auto & host_id = rt.hostid();
    const auto & org_id = rt.orgid();
    const auto & num_cpus = rt.numcpus();
    const auto & total_memory = rt.totalmemory();
    const auto & container_host_type = rt.containerhosttype();

    // Process each process in the CollectorProc
    for (const auto & process : rt.stats())
    {
        // Map each field according to column_positions (all 143 fields)
        for (size_t col_idx = 0; col_idx < column_positions.size(); ++col_idx)
        {
            if (const int pos = column_positions[col_idx]; pos >= 0 && pos < static_cast<int>(result_columns.size()))
            {
                // Map fields based on the 143-field mapping structure
                switch (col_idx)
                {
                    // Field 0: hostname
                    case HOSTNAME:
                        result_columns[pos]->insert(hostname);
                        break;

                    // Fields 1-72: stats.* (all process fields)
                    case PROCESSES_KEY:
                        result_columns[pos]->insert(process.key());
                        break;
                    case PROCESSES_PID:
                        result_columns[pos]->insert(process.pid());
                        break;
                    case PROCESSES_MEMORY_RSS:
                        result_columns[pos]->insert(process.memory().rss());
                        break;
                    case PROCESSES_MEMORY_VMS:
                        result_columns[pos]->insert(process.memory().vms());
                        break;
                    case PROCESSES_MEMORY_SWAP:
                        result_columns[pos]->insert(process.memory().swap());
                        break;
                    case PROCESSES_MEMORY_SHARED:
                        result_columns[pos]->insert(process.memory().shared());
                        break;
                    case PROCESSES_MEMORY_TEXT:
                        result_columns[pos]->insert(process.memory().text());
                        break;
                    case PROCESSES_MEMORY_LIB:
                        result_columns[pos]->insert(process.memory().lib());
                        break;
                    case PROCESSES_MEMORY_DATA:
                        result_columns[pos]->insert(process.memory().data());
                        break;
                    case PROCESSES_MEMORY_DIRTY:
                        result_columns[pos]->insert(process.memory().dirty());
                        break;
                    case PROCESSES_CPU_LAST_CPU:
                        result_columns[pos]->insert(process.cpu().lastcpu());
                        break;
                    case PROCESSES_CPU_TOTAL_PCT:
                        result_columns[pos]->insert(process.cpu().totalpct());
                        break;
                    case PROCESSES_CPU_USER_PCT:
                        result_columns[pos]->insert(process.cpu().userpct());
                        break;
                    case PROCESSES_CPU_SYSTEM_PCT:
                        result_columns[pos]->insert(process.cpu().systempct());
                        break;
                    case PROCESSES_CPU_NUM_THREADS:
                        result_columns[pos]->insert(process.cpu().numthreads());
                        break;
                    case PROCESSES_CPU_NICE:
                        result_columns[pos]->insert(process.cpu().nice());
                        break;
                    case PROCESSES_CPU_USER_TIME:
                        result_columns[pos]->insert(process.cpu().usertime());
                        break;
                    case PROCESSES_CPU_SYSTEM_TIME:
                        result_columns[pos]->insert(process.cpu().systemtime());
                        break;
                    case PROCESSES_CREATE_TIME:
                        result_columns[pos]->insert(process.createtime());
                        break;
                    case PROCESSES_OPEN_FD_COUNT:
                        result_columns[pos]->insert(process.openfdcount());
                        break;
                    case PROCESSES_STATE:
                        result_columns[pos]->insert((process.processstate()));
                        break;
                    case PROCESSES_IO_STAT_READ_RATE:
                        result_columns[pos]->insert(process.iostat().readrate());
                        break;
                    case PROCESSES_IO_STAT_WRITE_RATE:
                        result_columns[pos]->insert(process.iostat().writerate());
                        break;
                    case PROCESSES_IO_STAT_READ_BYTES_RATE:
                        result_columns[pos]->insert(process.iostat().readbytesrate());
                        break;
                    case PROCESSES_IO_STAT_WRITE_BYTES_RATE:
                        result_columns[pos]->insert(process.iostat().writebytesrate());
                        break;
                    case PROCESSES_CONTAINER_ID:
                        result_columns[pos]->insert(process.containerid());
                        break;
                    case PROCESSES_VOLUNTARY_CTX_SWITCHES:
                        result_columns[pos]->insert(process.voluntaryctxswitches());
                        break;
                    case PROCESSES_INVOLUNTARY_CTX_SWITCHES:
                        result_columns[pos]->insert(process.involuntaryctxswitches());
                        break;
                    case PROCESSES_BYTE_KEY:
                        result_columns[pos]->insert(process.bytekey());
                        break;
                    case PROCESSES_CONTAINER_BYTE_KEY:
                        result_columns[pos]->insert(process.containerbytekey());
                        break;
                    case PROCESSES_NETWORKS_CONNECTION_RATE:
                        result_columns[pos]->insert(process.networks().connectionrate());
                        break;
                    case PROCESSES_NETWORKS_BYTES_RATE:
                        result_columns[pos]->insert(process.networks().bytesrate());
                        break;

                    // Fields 73-80: host.* (CollectorProc level host)
                    case HOST_ID:
                        result_columns[pos]->insert(host_id);
                        break;
                    case HOST_ORG_ID:
                        result_columns[pos]->insert(org_id);
                        break;
                    case HOST_NUM_CPUS:
                        result_columns[pos]->insert(num_cpus);
                        break;
                    case HOST_TOTAL_MEMORY:
                        result_columns[pos]->insert(total_memory);
                        break;

                    // Fields 97-98: group fields
                    case GROUP_ID:
                        result_columns[pos]->insert(group_id);
                        break;
                    case GROUP_SIZE:
                        result_columns[pos]->insert(group_size);
                        break;

                    // Fields 99-139: containers.* (handle first container if exists)

                    // Fields 140-142: final fields
                    case CONTAINER_HOST_TYPE:
                        result_columns[pos]->insert(container_host_type);
                        break;

                    default:
                        result_columns[pos]->insertDefault();
                        break;
                }
            }
        }
    }

    result.setColumns(std::move(result_columns));
    return result;
}

inline Block
getMetric(const datadog::agentpayload::MetricPayload & metric_payload, const Block & header, const std::vector<int> & column_positions)
{
    if (column_positions.empty())
        return {};

    /// field index:
    /// resources.type: 0, array(low_cardinality(string)),
    /// resources.name: 1, array(string),
    /// metric: 2, low_cardinality(string),
    /// tags: 3, array(string)
    /// points.value: 4, float64,
    /// points.timestamp: 5, int64
    /// type: 6, enum()
    /// unit: 7, low_cardinality(string)
    /// source_type_name: 8, low_cardinality(string)
    /// interval: 9, int64
    /// metadata.origin.origin_product: 10, uint32
    /// metadata.origin.origin_category: 11, uint32
    /// metadata.origin.origin_service: 12, uint32
    static constexpr uint32_t resources_type_idx = 0;
    static constexpr uint32_t resources_name_idx = 1;
    static constexpr uint32_t metric_idx = 2;
    static constexpr uint32_t tags_idx = 3;
    static constexpr uint32_t point_value_idx = 4;
    static constexpr uint32_t point_timestamp_idx = 5;
    static constexpr uint32_t type_idx = 6;
    static constexpr uint32_t unit_idx = 7;
    static constexpr uint32_t source_type_name_idx = 8;
    static constexpr uint32_t interval_idx = 9;
    static constexpr uint32_t metadata_product_idx = 10;
    static constexpr uint32_t metadata_category_idx = 11;
    static constexpr uint32_t metadata_service_idx = 12;

    Block block = header.cloneEmpty();
    auto columns = block.mutateColumns();

    for (const auto & series : metric_payload.series())
    {
        const auto & metric = series.metric();
        const auto & tags = series.tags();
        auto type = series.type();
        const auto & unit = series.unit();
        const auto & source = series.source_type_name();
        auto interval = series.interval();
        const auto & origin = series.metadata().origin();

        for (const auto & pt : series.points())
        {
            /// resources
            if (column_positions[resources_type_idx] >= 0 || column_positions[resources_name_idx] >= 0)
            {
                Array arr_type, arr_name;
                for (const auto & res : series.resources())
                {
                    if (column_positions[resources_type_idx] >= 0)
                        arr_type.push_back(res.type());

                    if (column_positions[resources_name_idx] >= 0)
                        arr_name.push_back(res.name());
                }

                if (column_positions[resources_type_idx] >= 0)
                    columns[column_positions[resources_type_idx]]->insert(arr_type);

                if (column_positions[resources_name_idx] >= 0)
                    columns[column_positions[resources_name_idx]]->insert(arr_name);
            }

            if (column_positions[metric_idx] >= 0)
                columns[column_positions[metric_idx]]->insert(metric);

            /// tags
            if (column_positions[tags_idx] >= 0)
            {
                Array arr;
                for (const auto & tag : tags)
                    arr.push_back(tag);
                columns[column_positions[tags_idx]]->insert(arr);
            }

            if (column_positions[point_value_idx] >= 0)
                columns[column_positions[point_value_idx]]->insert(pt.value());
            if (column_positions[point_timestamp_idx] >= 0)
                columns[column_positions[point_timestamp_idx]]->insert(pt.timestamp());

            if (column_positions[type_idx] >= 0)
                columns[column_positions[type_idx]]->insert(type);

            if (column_positions[unit_idx] >= 0)
                columns[column_positions[unit_idx]]->insert(unit);

            if (column_positions[source_type_name_idx] >= 0)
                columns[column_positions[source_type_name_idx]]->insert(source);

            if (column_positions[interval_idx] >= 0)
                columns[column_positions[interval_idx]]->insert(interval);

            if (column_positions[metadata_product_idx] >= 0)
                columns[column_positions[metadata_product_idx]]->insert(origin.origin_product());
            if (column_positions[metadata_category_idx] >= 0)
                columns[column_positions[metadata_category_idx]]->insert(origin.origin_category());
            if (column_positions[metadata_service_idx] >= 0)
                columns[column_positions[metadata_service_idx]]->insert(origin.origin_service());
        }
    }
    block.setColumns(std::move(columns));
    return block;
}

inline Block getLog(const Poco::JSON::Array::Ptr & arr, const Block & header, const std::vector<int> & column_positions)
{
    if (!arr || column_positions.empty())
        return {};

    Block result = header.cloneEmpty();
    auto result_columns = result.mutateColumns();

    /// field index:
    /// message: 0, string,
    /// status: 1, low_cardinality(string),
    /// timestamp 2, int64,
    /// hostname: 3, string,
    /// service: 4, string,
    /// ddsource: 5, low_cardinality(string),
    /// ddtags: 6, string
    static constexpr uint32_t MESSAGE_IDX = 0;
    static constexpr uint32_t STATUS_IDX = 1;
    static constexpr uint32_t TIMESTAMP_IDX = 2;
    static constexpr uint32_t HOSTNAME_IDX = 3;
    static constexpr uint32_t SERVICE_IDX = 4;
    static constexpr uint32_t DD_SOURCE_IDX = 5;
    static constexpr uint32_t DD_TAGS_IDX = 6;

    for (unsigned int i = 0; i < arr->size(); i++)
    {
        auto log = arr->getObject(i);
        /// Map each field according to column_positions (all 7 fields)
        for (size_t col_idx = 0; col_idx < column_positions.size(); ++col_idx)
        {
            if (int pos = column_positions[col_idx]; pos >= 0 && pos < static_cast<int>(result_columns.size()))
            {
                switch (col_idx)
                {
                    case MESSAGE_IDX:
                        result_columns[pos]->insert(log->getValue<String>("message"));
                        break;
                    case STATUS_IDX:
                        result_columns[pos]->insert(log->getValue<String>("status"));
                        break;
                    case TIMESTAMP_IDX:
                        result_columns[pos]->insert(log->getValue<int64_t>("timestamp"));
                        break;
                    case HOSTNAME_IDX:
                        result_columns[pos]->insert(log->getValue<String>("hostname"));
                        break;
                    case SERVICE_IDX:
                        result_columns[pos]->insert(log->getValue<String>("service"));
                        break;
                    case DD_SOURCE_IDX:
                        result_columns[pos]->insert(log->getValue<String>("ddsource"));
                        break;
                    case DD_TAGS_IDX:
                        result_columns[pos]->insert(log->getValue<String>("ddtags"));
                        break;
                    default:
                        result_columns[pos]->insertDefault();
                        break;
                }
            }
        }
    }
    result.setColumns(std::move(result_columns));
    return result;
}

inline Block prepareBlock(const MessageType type, PODArray<char> && data, const Block & header, const std::vector<int> & column_positions)
{
    /// Create appropriate Block based on type with column mapping
    switch (type)
    {
        case MessageType::CollectorProc:
        {
            datadog::process_agent::CollectorProc proc;
            if (proc.ParseFromArray(data.data(), static_cast<UInt32>(data.size())))
                return getCollectorProcForProcess(proc, header, column_positions);
            break;
        }
        case MessageType::CollectorRealTime:
        {
            datadog::process_agent::CollectorRealTime rt;
            if (rt.ParseFromArray(data.data(), static_cast<UInt32>(data.size())))
                return getCollectorRealTimeForProcess(rt, header, column_positions);
            break;
        }
        case MessageType::CollectorConnections:
        case MessageType::ResCollector:
        case MessageType::CollectorContainer:
        case MessageType::CollectorContainerRealTime:
        case MessageType::CollectorPod:
        case MessageType::CollectorReplicaSet:
        case MessageType::CollectorDeployment:
        case MessageType::CollectorService:
        case MessageType::CollectorNode:
        case MessageType::CollectorCluster:
        case MessageType::CollectorJob:
        case MessageType::CollectorCronJob:
        case MessageType::CollectorDaemonSet:
        case MessageType::CollectorStatefulSet:
        case MessageType::CollectorPersistentVolume:
        case MessageType::CollectorPersistentVolumeClaim:
        case MessageType::CollectorProcDiscovery:
        case MessageType::CollectorRole:
        case MessageType::CollectorRoleBinding:
        case MessageType::CollectorClusterRole:
        case MessageType::CollectorClusterRoleBinding:
        case MessageType::CollectorServiceAccount:
        case MessageType::CollectorIngress:
        case MessageType::CollectorProcEvent:
        case MessageType::CollectorNamespace:
        case MessageType::CollectorManifest:
        case MessageType::CollectorManifestCRD:
        case MessageType::CollectorManifestCR:
        case MessageType::CollectorVerticalPodAutoscaler:
        case MessageType::CollectorHorizontalPodAutoscaler:
        case MessageType::CollectorNetworkPolicy:
        case MessageType::CollectorLimitRange:
        case MessageType::CollectorStorageClass:
        case MessageType::CollectorECSTask:
        case MessageType::CollectorPodDisruptionBudget:
            return {};
    }

    return {};
}

inline std::pair<MessageHeaderPtr, Block> decodeProcMsg(ReadBuffer & rb, const Block & header, const std::vector<int> & column_positions)
{
    try
    {
        /// Read header
        auto msg_header = readHeader(rb);

        /// Extract body data
        if (rb.eof())
        {
            throw std::runtime_error("Invalid message: body offset exceeds data size");
        }

        PODArray<char> data;
        {
            auto dest_buf = std::make_unique<WriteBufferFromVector<PODArray<char>>>(data);
            copyData(rb, *dest_buf);
            dest_buf->finalize();
        }

        /// unmarshall body data
        switch (msg_header->Encoding)
        {
            case MessageEncoding::Protobuf:
                // Parse binary protobuf
                return {msg_header, prepareBlock(msg_header->Type, std::move(data), header, column_positions)};
            case MessageEncoding::JSON:
                // TBD: Parse JSON (convert to string first), it only used for old version of datadog agent
                return {msg_header, {}};
            case MessageEncoding::Zstd1xPB:
            case MessageEncoding::ZstdPBxNoCgo:
            case MessageEncoding::ZstdPB:
                /// It is the defult encoding for new version of datadog agent
                /// First decompress, then parse as protobuf
                auto zstd_buf = wrapReadBufferWithCompressionMethod(
                    std::make_unique<ReadBufferFromMemory>(data.data(), data.size()), CompressionMethod::Zstd);

                PODArray<char> decompressed_data;
                auto buf = std::make_unique<WriteBufferFromVector<PODArray<char>>>(decompressed_data);
                copyData(*zstd_buf, *buf);
                buf->finalize();
                return {msg_header, prepareBlock(msg_header->Type, std::move(decompressed_data), header, column_positions)};
        }

        return {msg_header, {}};
    }
    catch (const std::exception & e)
    {
        throw std::runtime_error(std::string("decodeProcMsg failed: ") + e.what());
    }
}

inline Block decodeMetric(ReadBuffer & rb, const Block & header, const std::vector<int> & column_positions)
{
    try
    {
        PODArray<char> data;
        {
            auto dest_buf = std::make_unique<WriteBufferFromVector<PODArray<char>>>(data);
            copyData(rb, *dest_buf);
            dest_buf->finalize();
        }

        datadog::agentpayload::MetricPayload metric_payload;
        if (!metric_payload.ParseFromArray(data.data(), static_cast<UInt32>(data.size())))
            return {};

        /// unmarshall body data
        return getMetric(metric_payload, header, column_positions);
    }
    catch (const std::exception & e)
    {
        throw std::runtime_error(std::string("decodeMetric failed: ") + e.what());
    }
}

inline Block decodeLog(ReadBuffer & rb, const Block & header, const std::vector<int> & column_positions)
{
    try
    {
        String json_data;
        readStringUntilEOF(json_data, rb);

        /// unmarshall body data
        Poco::JSON::Parser parser;
        const auto msg = parser.parse(json_data).extract<Poco::JSON::Array::Ptr>();
        return getLog(msg, header, column_positions);
    }
    catch (const std::exception & e)
    {
        throw std::runtime_error(std::string("decodeLog failed: ") + e.what());
    }
}

}
}
