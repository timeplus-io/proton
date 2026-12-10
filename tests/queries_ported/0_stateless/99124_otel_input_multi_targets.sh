#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
export CLICKHOUSE_DATABASE=${CLICKHOUSE_DATABASE:="default"}
. "$CURDIR"/../shell_config.sh

db="${CLICKHOUSE_DATABASE}"
input_name="otel_input"

logs_stream="otel_logs"
metrics_gauge_stream="otel_metrics_gauge"
metrics_sum_stream="otel_metrics_sum"
metrics_histogram_stream="otel_metrics_histogram"
metrics_exponential_histogram_stream="otel_metrics_exponential_histogram"
metrics_summary_stream="otel_metrics_summary"
traces_stream="otel_traces"

full_input="${db}.${input_name}"
full_logs="${db}.${logs_stream}"
full_metrics_gauge="${db}.${metrics_gauge_stream}"
full_metrics_sum="${db}.${metrics_sum_stream}"
full_metrics_histogram="${db}.${metrics_histogram_stream}"
full_metrics_exponential_histogram="${db}.${metrics_exponential_histogram_stream}"
full_metrics_summary="${db}.${metrics_summary_stream}"
full_traces="${db}.${traces_stream}"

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
  echo "Failed to find a free TCP port for otel input."
  exit 1
fi

cleanup() {
  $CLICKHOUSE_CLIENT --multiquery >/dev/null 2>&1 <<SQL || true
DROP STREAM IF EXISTS ${full_input};
DROP STREAM IF EXISTS ${full_logs};
DROP STREAM IF EXISTS ${full_metrics_gauge};
DROP STREAM IF EXISTS ${full_metrics_sum};
DROP STREAM IF EXISTS ${full_metrics_histogram};
DROP STREAM IF EXISTS ${full_metrics_exponential_histogram};
DROP STREAM IF EXISTS ${full_metrics_summary};
DROP STREAM IF EXISTS ${full_traces};
SQL
}
trap cleanup EXIT

cleanup

$CLICKHOUSE_CLIENT --multiquery <<SQL
CREATE DATABASE IF NOT EXISTS ${db};
CREATE STREAM ${full_logs} (\`_raw\` string);
CREATE STREAM ${full_metrics_gauge} (\`_raw\` string);
CREATE STREAM ${full_metrics_sum} (\`_raw\` string);
CREATE STREAM ${full_metrics_histogram} (\`_raw\` string);
CREATE STREAM ${full_metrics_exponential_histogram} (\`_raw\` string);
CREATE STREAM ${full_metrics_summary} (\`_raw\` string);
CREATE STREAM ${full_traces} (\`_raw\` string);

CREATE INPUT ${full_input}
SETTINGS
  type='otel',
  protocol='http',
  tcp_port=${port},
  listen_host='127.0.0.1',
  logs_target_stream='${full_logs}',
  metrics_gauge_target_stream='${full_metrics_gauge}',
  metrics_sum_target_stream='${full_metrics_sum}',
  metrics_histogram_target_stream='${full_metrics_histogram}',
  metrics_exponential_histogram_target_stream='${full_metrics_exponential_histogram}',
  metrics_summary_target_stream='${full_metrics_summary}',
  traces_target_stream='${full_traces}';
SQL

verbose_out=$($CLICKHOUSE_CLIENT -q "SHOW INPUTS FROM ${db} SETTINGS verbose=true FORMAT TSVRaw")
fields=$(echo "${verbose_out}" | awk -F$'\\t' '{print NF}')
if [ "${fields}" != "7" ]; then
  echo "SHOW INPUTS ... SETTINGS verbose=true must return 7 columns, got ${fields}."
  echo "${verbose_out}"
  exit 1
fi

first_row=$(echo "${verbose_out}" | head -n 1)
out_db=$(echo "${first_row}" | awk -F$'\\t' '{print $1}')
out_name=$(echo "${first_row}" | awk -F$'\\t' '{print $2}')
out_type=$(echo "${first_row}" | awk -F$'\\t' '{print $3}')
out_targets=$(echo "${first_row}" | awk -F$'\\t' '{print $4}')

if [ "${out_db}" != "${db}" ]; then
  echo "SHOW INPUTS verbose first column must be database '${db}', got '${out_db}'."
  echo "${verbose_out}"
  exit 1
fi
if [ "${out_name}" != "${input_name}" ]; then
  echo "SHOW INPUTS verbose second column must be name '${input_name}', got '${out_name}'."
  echo "${verbose_out}"
  exit 1
fi
if [ "${out_type}" != "otel" ]; then
  echo "SHOW INPUTS verbose third column must be type 'otel', got '${out_type}'."
  echo "${verbose_out}"
  exit 1
fi

for expected in "${full_logs}" "${full_metrics_exponential_histogram}" "${full_metrics_gauge}" "${full_metrics_histogram}" "${full_metrics_sum}" "${full_metrics_summary}" "${full_traces}"
do
  if ! echo "${out_targets}" | grep -q "${expected}"; then
    echo "SHOW INPUTS verbose fourth column must include target stream '${expected}'."
    echo "${verbose_out}"
    exit 1
  fi
done

sys_targets_out=$($CLICKHOUSE_CLIENT -q "SELECT target_streams FROM system.inputs WHERE database='${db}' AND name='${input_name}' FORMAT TSVRaw")
for expected in "${full_logs}" "${full_metrics_exponential_histogram}" "${full_metrics_gauge}" "${full_metrics_histogram}" "${full_metrics_sum}" "${full_metrics_summary}" "${full_traces}"
do
  if ! echo "${sys_targets_out}" | grep -q "${expected}"; then
    echo "system.inputs.target_streams must include '${expected}'."
    echo "${sys_targets_out}"
    exit 1
  fi
done

echo "OK"
