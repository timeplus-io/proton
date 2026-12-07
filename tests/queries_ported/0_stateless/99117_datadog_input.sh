#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

db="test_99117"
input="${db}.dda_input"

port=$(python3 - <<'PY'
import socket

s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind(("127.0.0.1", 0))
port = s.getsockname()[1]
s.close()
print(port)
PY
)

if ! [[ "${port}" =~ ^[0-9]+$ ]]; then
  echo "Failed to find a free TCP port for datadog input."
  exit 1
fi

cleanup() {
  $CLICKHOUSE_CLIENT -q "DROP DATABASE IF EXISTS ${db} CASCADE" >/dev/null 2>&1 || true
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT --multiquery <<SQL
DROP DATABASE IF EXISTS ${db} CASCADE;
CREATE DATABASE ${db};

CREATE STREAM ${db}.dda_metrics
(
    metric string,
    \`points.value\` float64,
    \`points.timestamp\` int64,
    type enum8('gauge' = 0, 'rate' = 1, 'count' = 2)
);

CREATE STREAM ${db}.dda_logs
(
    message string,
    timestamp int64
);

CREATE STREAM ${db}.dda_processes
(
    \`processes.pid\` int32
);
SQL

# at least one target stream is required
$CLICKHOUSE_CLIENT -q "CREATE INPUT ${db}.invalid SETTINGS type='datadog', tcp_port=${port}" 2>&1 \
  | grep -q "At least one of 'metrics_target_stream'" && echo "missing-target-ok" || echo "missing-target-failed"

# give the input server a moment to register its listening port
$CLICKHOUSE_CLIENT --multiquery <<SQL
CREATE INPUT ${input} SETTINGS type='datadog', tcp_port=${port}, listen_host='127.0.0.1', metrics_target_stream='${db}.dda_metrics', logs_target_stream='${db}.dda_logs', processes_target_stream='${db}.dda_processes';
SELECT sleep(2) FORMAT Null;
SQL

# the listening port is unique among input external streams
$CLICKHOUSE_CLIENT -q "CREATE INPUT ${db}.dda_duplicate SETTINGS type='datadog', tcp_port=${port}, listen_host='127.0.0.1', metrics_target_stream='${db}.dda_metrics'" 2>&1 \
  | grep -q "already occupied" && echo "duplicate-port-ok" || echo "duplicate-port-failed"

targets=$($CLICKHOUSE_CLIENT -q "SELECT target_streams FROM system.inputs WHERE database='${db}' AND name='dda_input' FORMAT TSVRaw")
for expected in "${db}.dda_metrics" "${db}.dda_logs" "${db}.dda_processes"
do
  if ! echo "${targets}" | grep -q "${expected}"; then
    echo "system.inputs.target_streams must include '${expected}', got '${targets}'."
    exit 1
  fi
done

# dropping a target stream of an input is blocked
$CLICKHOUSE_CLIENT -q "DROP STREAM ${db}.dda_logs" 2>&1 \
  | grep -q "HAVE_DEPENDENT_OBJECTS" && echo "dependent-drop-ok" || echo "dependent-drop-failed"

echo "OK"