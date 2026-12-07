#pragma once

#include <base/types.h>

namespace DB
{
namespace StreamTypes
{
    inline constexpr String KAFKA = "kafka";
    inline constexpr String REDPANDA = "redpanda";
    inline constexpr String PULSAR = "pulsar";
    inline constexpr String TIMEPLUS = "timeplus";
    inline constexpr String LOG = "log";
    inline constexpr String ICEBERG = "iceberg";
    inline constexpr String HTTP = "http";
    inline constexpr String NATS_JETSTREAM = "nats_jetstream";
}

namespace ExternalStreamTypes
{
    inline constexpr String PYTHON = "python";
    inline constexpr String SPLUNK_HEC_OUTPUT = "splunk-hec-output";
    inline constexpr String MICROSOFT_SENTINEL = "microsoft-sentinel";
    inline constexpr String ELASTIC = "elastic";
    inline constexpr String SPLUNK_HEC = "splunk-hec";
    inline constexpr String SPLUNK_S2S = "splunk-s2s";
    inline constexpr String SYSLOG = "syslog";
    inline constexpr String NETFLOW = "netflow";
    inline constexpr String OTEL = "otel";
    inline constexpr String DATADOG = "datadog";
}
}
