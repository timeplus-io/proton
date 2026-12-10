#include <Server/Datadog/DatadogAgentCollectorHandler.h>

#include "config.h"

#if USE_GRPC

#include <ExternalProtocols/Datadog/DDAModel.h>
#include <Storages/ExternalStream/Datadog/DatadogAgent.h>
#include "agent.grpc.pb.h"

#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>


using ResCollector = datadog::process_agent::ResCollector;
using ResCollector_Header = datadog::process_agent::ResCollector_Header;

namespace DB
{
DatadogAgentCollectorHandler::DatadogAgentCollectorHandler(IServer & server_, LoggerPtr & logger_) : DatadogAgentHandler(server_, logger_)
{
    /// field naming convention: 1. lower_case; 2. name is the field name in protobuf definition 3. multiple words are separated by '_'
    ///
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
    /// processes.service_discovery.dd_service_name.source: 66, enum/int16 (field=3)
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
    const std::vector<std::string> columns = {
        "hostname", // field=2
        "processes.key", // field=3 (processes)
        "processes.pid", // field=3 (processes)
        "processes.host.id", // field=3 (processes)
        "processes.host.org_id", // field=3 (processes)
        "processes.host.name", // field=3 (processes)
        "processes.host.all_tags", // field=3 (processes)
        "processes.host.num_cpus", // field=3 (processes)
        "processes.host.total_memory", // field=3 (processes)
        "processes.host.tag_index", // field=3 (processes)
        "processes.host.tags_modified", // field=3 (processes)
        "processes.command.args", // field=3 (processes)
        "processes.command.cwd", // field=3 (processes)
        "processes.command.root", // field=3 (processes)
        "processes.command.on_disk", // field=3 (processes)
        "processes.command.ppid", // field=3 (processes)
        "processes.command.pgroup", // field=3 (processes)
        "processes.command.exe", // field=3 (processes)
        "processes.command.comm", // field=3 (processes)
        "processes.user.name", // field=3 (processes)
        "processes.user.uid", // field=3 (processes)
        "processes.user.gid", // field=3 (processes)
        "processes.user.euid", // field=3 (processes)
        "processes.user.egid", // field=3 (processes)
        "processes.user.suid", // field=3 (processes)
        "processes.user.sgid", // field=3 (processes)
        "processes.memory.rss", // field=3 (processes)
        "processes.memory.vms", // field=3 (processes)
        "processes.memory.swap", // field=3 (processes)
        "processes.memory.shared", // field=3 (processes)
        "processes.memory.text", // field=3 (processes)
        "processes.memory.lib", // field=3 (processes)
        "processes.memory.data", // field=3 (processes)
        "processes.memory.dirty", // field=3 (processes)
        "processes.cpu.last_cpu", // field=3 (processes)
        "processes.cpu.total_pct", // field=3 (processes)
        "processes.cpu.user_pct", // field=3 (processes)
        "processes.cpu.system_pct", // field=3 (processes)
        "processes.cpu.num_threads", // field=3 (processes)
        "processes.cpu.nice", // field=3 (processes)
        "processes.cpu.user_time", // field=3 (processes)
        "processes.cpu.system_time", // field=3 (processes)
        "processes.create_time", // field=3 (processes)
        "processes.open_fd_count", // field=3 (processes)
        "processes.state", // field=3 (processes)
        "processes.io_stat.read_rate", // field=3 (processes)
        "processes.io_stat.write_rate", // field=3 (processes)
        "processes.io_stat.read_bytes_rate", // field=3 (processes)
        "processes.io_stat.write_bytes_rate", // field=3 (processes)
        "processes.container_id", // field=3 (processes)
        "processes.container_key", // field=3 (processes)
        "processes.voluntary_ctx_switches", // field=3 (processes)
        "processes.involuntary_ctx_switches", // field=3 (processes)
        "processes.byte_key", // field=3 (processes)
        "processes.container_byte_key", // field=3 (processes)
        "processes.ns_pid", // field=3 (processes)
        "processes.networks.connection_rate", // field=3 (processes)
        "processes.networks.bytes_rate", // field=3 (processes)
        "processes.process_context", // field=3 (processes)
        "processes.tags", // field=3 (processes)
        "processes.language", // field=3 (processes)
        "processes.port_info.tcp", // field=3 (processes)
        "processes.port_info.udp", // field=3 (processes)
        "processes.service_discovery.generated_service_name.name", // field=3 (processes)
        "processes.service_discovery.generated_service_name.source", // field=3 (processes)
        "processes.service_discovery.dd_service_name.name", // field=3 (processes)
        "processes.service_discovery.dd_service_name.source", // field=3 (processes)
        "processes.service_discovery.additional_generated_names.name", // field=3 (processes)
        "processes.service_discovery.additional_generated_names.source", // field=3 (processes)
        "processes.service_discovery.tracer_metadata.runtime_id", // field=3 (processes)
        "processes.service_discovery.tracer_metadata.service_name", // field=3 (processes)
        "processes.service_discovery.apm_instrumentation", // field=3 (processes)
        "processes.injection_state", // field=3 (processes)
        "host.id", // field=4 (host)
        "host.org_id", // field=4 (host)
        "host.name", // field=4 (host)
        "host.all_tags", // field=4 (host)
        "host.num_cpus", // field=4 (host)
        "host.total_memory", // field=4 (host)
        "host.tag_index", // field=4 (host)
        "host.tags_modified", // field=4 (host)
        "info.uuid", // field=5 (info)
        "info.os.name", // field=5 (info)
        "info.os.platform", // field=5 (info)
        "info.os.family", // field=5 (info)
        "info.os.version", // field=5 (info)
        "info.os.kernel_version", // field=5 (info)
        "info.cpus.number", // field=5 (info)
        "info.cpus.vendor", // field=5 (info)
        "info.cpus.family", // field=5 (info)
        "info.cpus.model", // field=5 (info)
        "info.cpus.physical_id", // field=5 (info)
        "info.cpus.core_id", // field=5 (info)
        "info.cpus.cores", // field=5 (info)
        "info.cpus.mhz", // field=5 (info)
        "info.cpus.cache_size", // field=5 (info)
        "info.total_memory", // field=5 (info)
        "group_id", // field=6
        "group_size", // field=7
        "containers.type", // field=10 (containers)
        "containers.id", // field=10 (containers)
        "containers.cpu_limit", // field=10 (containers)
        "containers.memory_limit", // field=10 (containers)
        "containers.state", // field=10 (containers)
        "containers.health", // field=10 (containers)
        "containers.created", // field=10 (containers)
        "containers.rbps", // field=10 (containers)
        "containers.wbps", // field=10 (containers)
        "containers.key", // field=10 (containers)
        "containers.net_rcvd_ps", // field=10 (containers)
        "containers.net_sent_ps", // field=10 (containers)
        "containers.net_rcvd_bps", // field=10 (containers)
        "containers.net_sent_bps", // field=10 (containers)
        "containers.user_pct", // field=10 (containers)
        "containers.system_pct", // field=10 (containers)
        "containers.total_pct", // field=10 (containers)
        "containers.mem_rss", // field=10 (containers)
        "containers.mem_cache", // field=10 (containers)
        "containers.host.id", // field=10 (containers)
        "containers.host.org_id", // field=10 (containers)
        "containers.host.name", // field=10 (containers)
        "containers.host.all_tags", // field=10 (containers)
        "containers.host.num_cpus", // field=10 (containers)
        "containers.host.total_memory", // field=10 (containers)
        "containers.host.tag_index", // field=10 (containers)
        "containers.host.tags_modified", // field=10 (containers)
        "containers.started", // field=10 (containers)
        "containers.byte_key", // field=10 (containers)
        "containers.tags", // field=10 (containers)
        "containers.addresses.ip", // field=10 (containers)
        "containers.addresses.port", // field=10 (containers)
        "containers.addresses.protocol", // field=10 (containers)
        "containers.thread_count", // field=10 (containers)
        "containers.thread_limit", // field=10 (containers)
        "containers.mem_usage", // field=10 (containers)
        "containers.cpu_usage_ns", // field=10 (containers)
        "containers.mem_accounted", // field=10 (containers)
        "containers.cpu_request", // field=10 (containers)
        "containers.memory_request", // field=10 (containers)
        "containers.repo_digest", // field=10 (containers)
        "network_id", // field=11
        "container_host_type", // field=12
        "hint_mask" // field=14
    };
    const StoragePtr storage = server.getTargetStream(ExternalStream::DDADataType::Process);

    prepareInsertQuery(storage, columns);
}

Block DatadogAgentCollectorHandler::parseToBlock(ReadBuffer & rb)
{
    auto [msg_header, block] = DDA::decodeProcMsg(rb, header, dda_column_positions);
    LOG_DEBUG(logger, "Process [{}] data from datadog", msg_header->Type);
    return block;
}

void DatadogAgentCollectorHandler::sendResponse(HTTPServerResponse & response, HTTPStatus status)
{
    WriteBufferFromOwnString wb;
    DDA::MessageHeader msg_header;
    msg_header.Version = DDA::MessageVersion::V3;
    msg_header.Encoding = DDA::MessageEncoding::Protobuf;
    msg_header.Type = DDA::MessageType::ResCollector;
    DDA::writeHeaderV3(msg_header, wb);

    ResCollector res;
    auto * res_header = res.mutable_header();
    res_header->set_type(4);
    auto * res_status = res.mutable_status();
    //res_status->set_activeclients(1);
    res_status->set_interval(20);

    const auto source = res.SerializeAsString();
    wb.write(source.data(), source.size());
    wb.finalize();

    response.setStatusAndReason(status);
    response.setContentType("application/x-protobuf");
    response.setContentLength(wb.str().size());
    response.send()->write(wb.str());
}

}

#else

#include <Common/ErrorCodes.h>

namespace DB
{
namespace ErrorCodes
{
extern const int SUPPORT_IS_DISABLED;
}

DatadogAgentCollectorHandler::DatadogAgentCollectorHandler(IServer & server_, LoggerPtr & logger_) : DatadogAgentHandler(server_, logger_) { }

Block DatadogAgentCollectorHandler::parseToBlock(ReadBuffer &)
{
    throw DDAException{
        HTTPStatus::HTTP_NOT_IMPLEMENTED,
        "Datadog Agent external stream requires gRPC support, but GRPC is disabled in this build.",
        ErrorCodes::SUPPORT_IS_DISABLED};
}

void DatadogAgentCollectorHandler::sendResponse(HTTPServerResponse & response, HTTPStatus status)
{
    DatadogAgentHandler::sendResponse(response, status);
}

}

#endif
