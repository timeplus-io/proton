#!/usr/bin/env bash
# Tags: no-parallel
# Verify Prometheus HELP/TYPE metadata for external stream metrics.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# start-local-proton.sh picks the Prometheus port as DEFAULT_PROMETHEUS_PORT
# (9363) + offset-from-DEFAULT_NODE_TCP_PORT (8463) = tcp_port + 900.
PROM_PORT=$((${CLICKHOUSE_PORT_TCP:-8463} + 900))
STREAM="prom_es_99964_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP STREAM IF EXISTS ${STREAM}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

# Sanity-check the endpoint; skip if Prometheus is disabled or on a different port.
metrics=$(${CLICKHOUSE_CURL} "http://${CLICKHOUSE_HOST}:${PROM_PORT}/metrics" || true)
if ! grep -q '^ProtonProfileEvents' <<< "$metrics"; then
    echo "0"
    exit 0
fi

cleanup
${CLICKHOUSE_CLIENT} -q "CREATE EXTERNAL STREAM ${STREAM} (a string) SETTINGS type='http', url='http://127.0.0.1:1/x', data_format='JSONEachRow'"

metrics=$(${CLICKHOUSE_CURL} "http://${CLICKHOUSE_HOST}:${PROM_PORT}/metrics")

for metric in BatchFlushes MessagesByRow MessagesBySize MessagesDropped MessagesReceived ParseErrors ReadBytes ReadFailed ReadRows RetryQueueDepth WrittenBytes WrittenFailed WrittenRows; do
    prefix="ProtonExternalStream_${metric}"
    grep -m1 -E "^# HELP ${prefix} " <<< "$metrics"
    grep -m1 -E "^# TYPE ${prefix} " <<< "$metrics"
    grep -m1 -E "^${prefix}\{database=\"[^\"]*\", name=\"${STREAM}\"\} " <<< "$metrics" | sed -E 's/\{.*\} / /'
done