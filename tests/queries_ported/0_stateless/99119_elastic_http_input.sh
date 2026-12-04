#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Some runners enable xtrace globally; disable to keep stderr clean for test harness.
set +x 2>/dev/null || true

set -euo pipefail

DB="db_99119"
TARGET_STREAM="${DB}.ingest"
EXTERNAL_NAME="${DB}.elastic_http"
# Pick a port for the Elastic HTTP external stream. Prefer 9200; fall back if busy.
find_free_port() {
  local start="${1:-9200}"
  local end="${2:-9300}"
  for ((p=start; p<=end; p++)); do
    if ! lsof -i tcp:"${p}" -s tcp:LISTEN >/dev/null 2>&1; then
      echo "${p}"
      return 0
    fi
  done
  return 1
}

ELASTIC_PORT=$(find_free_port 9200 9300 || echo 9200)
BASE_URL="http://${CLICKHOUSE_HOST}:${ELASTIC_PORT}"

echo "Setup: create target stream and Elastic HTTP external stream"
$CLICKHOUSE_CLIENT --multiquery <<EOF
DROP DATABASE IF EXISTS ${DB} CASCADE;

CREATE DATABASE IF NOT EXISTS ${DB};
-- Target stream must contain three required string columns: _index, _id, _raw
CREATE STREAM IF NOT EXISTS ${TARGET_STREAM} (
  _raw string,
  _index string,
  _id string
);

-- Create External Stream (Elastic HTTP server)
-- Required settings: type, tcp_port, target_stream; secure optional (default false)
CREATE EXTERNAL STREAM ${EXTERNAL_NAME}
SETTINGS
  type='elastic',
  tcp_port=${ELASTIC_PORT},
  target_stream='${TARGET_STREAM}',
  secure=0;
EOF

sleep 0.5

echo "Health checks"
# Root should respond with simple OK and Elastic product header
${CLICKHOUSE_CURL} -sS -D- -X GET "${BASE_URL}/" -o /dev/null | awk 'BEGIN{ok=0} /X-Elastic-Product: Elasticsearch/{ok=1} END{print ok}'
# Ping endpoint
${CLICKHOUSE_CURL} -sS -X GET "${BASE_URL}/ping"
# License endpoint (shape only)
${CLICKHOUSE_CURL} -sS -X GET "${BASE_URL}/_license" | jq '.license | type' 2>/dev/null || true

echo "Positive: bulk with explicit _index and _id"
cat >"${CLICKHOUSE_TMP}/99119_bulk1.ndjson" <<BULK
{"index":{"_index":"web","_id":"1"}}
{"field1":"value1","field2":"value2"}
{"create":{"_index":"web","_id":"2"}}
{"field1":"value3","field2":"value4"}
BULK

${CLICKHOUSE_CURL} -sS -X POST \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @"${CLICKHOUSE_TMP}/99119_bulk1.ndjson" \
  "${BASE_URL}/_bulk" | jq '{errors, items_length: (.items|length)}'

echo "Positive: bulk with index in path"
cat >"${CLICKHOUSE_TMP}/99119_bulk2.ndjson" <<BULK
{"index":{"_id":"3"}}
{"field":"x"}
{"create":{"_id":"4"}}
{"field":"y"}
BULK

${CLICKHOUSE_CURL} -sS -X POST \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @"${CLICKHOUSE_TMP}/99119_bulk2.ndjson" \
  "${BASE_URL}/logs/_bulk" | jq '{errors, items_length: (.items|length)}'

echo "Positive: gzip-compressed bulk"
gzip -c "${CLICKHOUSE_TMP}/99119_bulk1.ndjson" > "${CLICKHOUSE_TMP}/99119_bulk1.gz"
${CLICKHOUSE_CURL} -sS -X POST \
  -H 'Content-Type: application/x-ndjson' \
  -H 'Content-Encoding: gzip' \
  --data-binary @"${CLICKHOUSE_TMP}/99119_bulk1.gz" \
  "${BASE_URL}/_bulk" | jq '{errors, items_length: (.items|length)}'

echo "Negative: wrong HTTP method (GET)"
${CLICKHOUSE_CURL} -sS -X GET "${BASE_URL}/_bulk" | jq '{errors, items}'

echo "Negative: unsupported update/delete"
cat >"${CLICKHOUSE_TMP}/99119_bulk_bad_actions.ndjson" <<BULK
{"update":{"_index":"web","_id":"99"}}
{"doc":{"field":"updated"}}
{"delete":{"_index":"web","_id":"100"}}
BULK
${CLICKHOUSE_CURL} -sS -X POST \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @"${CLICKHOUSE_TMP}/99119_bulk_bad_actions.ndjson" \
  "${BASE_URL}/_bulk" | jq '{errors, items}'

echo "Negative: malformed JSON action line"
printf '{"index": {"_index": "oops"}\n{"x":1}\n' > "${CLICKHOUSE_TMP}/99119_bulk_malformed.ndjson"
# Some runners treat the word "Exception" in stdout as a hard failure; emit a compact summary instead.
${CLICKHOUSE_CURL} -sS -X POST \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @"${CLICKHOUSE_TMP}/99119_bulk_malformed.ndjson" \
  "${BASE_URL}/_bulk" | jq '{errors, has_error_message: has("error_message")}' 2>/dev/null || true

echo "Negative: missing source line"
printf '{"index": {"_index": "web", "_id": "x"}}\n' > "${CLICKHOUSE_TMP}/99119_bulk_missing_source.ndjson"
${CLICKHOUSE_CURL} -sS -X POST \
  -H 'Content-Type: application/x-ndjson' \
  --data-binary @"${CLICKHOUSE_TMP}/99119_bulk_missing_source.ndjson" \
  "${BASE_URL}/_bulk" | jq '{errors, items}'

sleep 2
echo "Verify ingested rows"
$CLICKHOUSE_CLIENT --query="SELECT _index, _id, _raw FROM table(${TARGET_STREAM}) ORDER BY _index, _id FORMAT TSVWithNames"

echo "Teardown"
$CLICKHOUSE_CLIENT --multiquery <<EOF
DROP STREAM IF EXISTS ${EXTERNAL_NAME};
DROP STREAM IF EXISTS ${TARGET_STREAM};
DROP DATABASE IF EXISTS ${DB} CASCADE;
EOF
