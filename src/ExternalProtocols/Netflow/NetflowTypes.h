#pragma once

#include <Core/Types.h>

#include <absl/container/flat_hash_map.h>

namespace DB::Netflow
{

/// Parsed NetFlow record with normalized core fields and native tail fields.
struct FlowRecord
{
    /// Hot Fields (Time/Duration) - Accessed most frequently
    Int64 time_us = 0;
    UInt64 duration_ms = 0;

    /// 64-bit scalar fields
    std::optional<Int64> start_time_us;
    std::optional<Int64> end_time_us;
    std::optional<UInt64> bytes;
    std::optional<UInt64> packets;

    /// Pointer-sized / Container fields
    String src_ip_port;
    std::optional<String> netflow_raw;
    std::optional<String> src_ip;
    std::optional<String> dst_ip;
    std::optional<String> next_hop;
    absl::flat_hash_map<String, String> fields;

    /// 32-bit fields
    std::optional<UInt32> src_as;
    std::optional<UInt32> dst_as;
    std::optional<UInt32> input_if_index;
    std::optional<UInt32> output_if_index;

    /// 16-bit fields
    UInt16 version = 0;
    std::optional<UInt16> src_port;
    std::optional<UInt16> dst_port;
    std::optional<UInt16> src_vlan;
    std::optional<UInt16> dst_vlan;

    /// 8-bit / Boolean fields
    bool netflow_fail = false;
    std::optional<UInt8> protocol;
    std::optional<UInt8> ip_version;
    std::optional<UInt8> tcp_flags;
    std::optional<UInt8> tos;
};

}
