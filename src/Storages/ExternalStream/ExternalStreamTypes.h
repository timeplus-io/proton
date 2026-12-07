#pragma once

#include <base/types.h>


namespace DB::ExternalStreamTypes
{
    constexpr String KAFKA = "kafka";
    constexpr String REDPANDA = "redpanda";
    constexpr String PULSAR = "pulsar";
    constexpr String TIMEPLUS = "timeplus";
    constexpr String LOG = "log";
    constexpr String ICEBERG = "iceberg";
    constexpr String HTTP = "http";
    constexpr String SPLUNK_S2S = "splunk-s2s";
    constexpr String SPLUNK_HEC = "splunk-hec";
    constexpr String SPLUNK_HEC_OUTPUT = "splunk-hec-output";
    constexpr String SYSLOG = "syslog";
    constexpr String NETFLOW = "netflow";
    constexpr String OTEL = "otel";
    constexpr String MICROSOFT_SENTINEL = "microsoft-sentinel";
    constexpr String ELASTIC = "elastic";
    constexpr String DATADOG = "datadog";
    constexpr String PYTHON = "python";
    constexpr String NATS_JETSTREAM = "nats_jetstream";
}
