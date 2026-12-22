#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

DISK_NAME="d_99942_${CLICKHOUSE_DATABASE}"
POLICY_NAME="p_99942_${CLICKHOUSE_DATABASE}"
CLIENT="$CLICKHOUSE_CLIENT"

cleanup()
{
    $CLIENT --query "DROP STORAGE POLICY IF EXISTS ${POLICY_NAME}" >/dev/null 2>&1 || true
    $CLIENT --query "DROP DISK IF EXISTS ${DISK_NAME}" >/dev/null 2>&1 || true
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

# A plain local blob disk behaves like s3_plain: write-once, no directory renames.
$CLIENT --query "CREATE DISK ${DISK_NAME} disk(type = local_blob_storage, metadata_type = plain, path = '${CUSTOM_DISK_BASE%/}/${DISK_NAME}/')"
$CLIENT --query "SELECT 'write_once=' || to_string(is_write_once) FROM system.disks WHERE name = '${DISK_NAME}'"

error=$($CLIENT --query "
    CREATE STORAGE POLICY ${POLICY_NAME} AS \$\$
    volumes:
        hot:
            disk: default
        cold:
            disk: ${DISK_NAME}
    \$\$" 2>&1 || true)
if grep -q "is write-once (e.g. s3_plain) and cannot store data parts" <<< "$error"; then
    echo "rejected write-once disk"
else
    echo "FAIL: unexpected result: $error"
    exit 1
fi

$CLIENT --query "SELECT 'policies=' || to_string(count()) FROM system.storage_policies WHERE policy_name = '${POLICY_NAME}'"
