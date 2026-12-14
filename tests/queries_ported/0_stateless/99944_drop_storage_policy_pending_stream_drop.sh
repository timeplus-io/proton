#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

CLIENT="$CLICKHOUSE_CLIENT"
DISK_NAME="d_99944_${CLICKHOUSE_DATABASE}"
POLICY_NAME="p_99944_${CLICKHOUSE_DATABASE}"
STREAM_NAME="s_99944"
QUERY_ID="99944_hold_${CLICKHOUSE_DATABASE}"
BG_PID=""

cleanup()
{
    [[ -n "$BG_PID" ]] && wait "$BG_PID" 2>/dev/null || true
    $CLIENT --multiquery --query "
        DROP STREAM IF EXISTS ${STREAM_NAME} SYNC;
        DROP STORAGE POLICY IF EXISTS ${POLICY_NAME};
        DROP DISK IF EXISTS ${DISK_NAME};" >/dev/null 2>&1 || true
}

trap cleanup EXIT
cleanup

DEFAULT_DISK_PATH=$($CLIENT --query "SELECT path FROM system.disks WHERE name = 'default'")
PREPROCESSED_CONFIG="${DEFAULT_DISK_PATH%/}/preprocessed_configs/config.xml"
CUSTOM_DISK_BASE=$(sed -n 's|.*<custom_local_disks_base_directory>\(.*\)</custom_local_disks_base_directory>.*|\1|p' "${PREPROCESSED_CONFIG}" | head -n 1)
if [[ -z "${CUSTOM_DISK_BASE}" ]]; then
    echo "FAIL: custom_local_disks_base_directory is missing from ${PREPROCESSED_CONFIG}"
    exit 1
fi

$CLIENT --multiquery --query "
CREATE DISK ${DISK_NAME} disk(type = local, path = '${CUSTOM_DISK_BASE%/}/${DISK_NAME}/');
CREATE STORAGE POLICY ${POLICY_NAME} AS \$\$
volumes:
    hot:
        disk: default
    cold:
        disk: ${DISK_NAME}
\$\$;
CREATE STREAM ${STREAM_NAME} (i int32) SETTINGS storage_policy = '${POLICY_NAME}', flush_threshold_ms = 10;
INSERT INTO ${STREAM_NAME} (i) SELECT number FROM numbers(8);"
sleep 0.5

UUID=$($CLIENT --query "SELECT uuid FROM system.tables WHERE database = current_database() AND name = '${STREAM_NAME}'")
DATA_DIR="${DEFAULT_DISK_PATH%/}/store/${UUID}"
[[ -d "${DATA_DIR}" ]] || { echo "FAIL: data dir ${DATA_DIR} not found"; exit 1; }

# A query holding the storage keeps the deferred data cleanup pending after DROP STREAM.
# Eight rows at three seconds each give the subsequent DDL enough headroom to run while
# the query is still alive without keeping the case slow.
$CLIENT --query_id="${QUERY_ID}" --query "SELECT sleep_each_row(3) FROM table(${STREAM_NAME}) FORMAT Null" &
BG_PID=$!
# The client needs a few seconds to connect; once it does the query is running.
sleep 6

$CLIENT --query "DROP STREAM ${STREAM_NAME}"

error=$($CLIENT --query "DROP STORAGE POLICY ${POLICY_NAME}" 2>&1 || true)
if grep -q "CANNOT_DELETE_STORAGE_POLICY" <<< "$error"; then
    echo "policy drop rejected while stream cleanup is pending"
else
    echo "FAIL: policy drop was not rejected: ${error:-succeeded}"
    exit 1
fi

wait "$BG_PID"
BG_PID=""

for _ in {1..240}; do
    [[ -d "${DATA_DIR}" ]] || break
    sleep 0.25
done
if [[ -d "${DATA_DIR}" ]]; then
    echo "FAIL: data dir of the dropped stream is still present"
    exit 1
fi
echo "data dir removed"

$CLIENT --query "DROP STORAGE POLICY ${POLICY_NAME}"
echo "policy dropped"
