#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

CLIENT="$CLICKHOUSE_CLIENT"
PARTS_LIMIT_STREAM="99940_optimize_parts_limit"
BYTES_LIMIT_STREAM="99940_optimize_bytes_limit"
NO_MERGE_VOLUME_STREAM="99940_optimize_no_merge_volume"
POLICY_NAME="p_99940_${CLICKHOUSE_DATABASE}"

cleanup()
{
    $CLIENT --query "DROP STREAM IF EXISTS ${PARTS_LIMIT_STREAM} SYNC" >/dev/null 2>&1 || true
    $CLIENT --query "DROP STREAM IF EXISTS ${BYTES_LIMIT_STREAM} SYNC" >/dev/null 2>&1 || true
    $CLIENT --query "DROP STREAM IF EXISTS ${NO_MERGE_VOLUME_STREAM} SYNC" >/dev/null 2>&1 || true

    policy_references=1
    for _ in {1..20}; do
        policy_references=$($CLIENT --query "
            SELECT count()
            FROM system.storage_policies
            WHERE policy_name = '${POLICY_NAME}' AND used_by LIKE '%${NO_MERGE_VOLUME_STREAM}%'" 2>/dev/null || echo 1)
        [[ "$policy_references" == "0" ]] && break
        sleep 0.5
    done

    if [[ "$policy_references" != "0" ]]; then
        echo "FAIL: storage policy ${POLICY_NAME} is still referenced after cleanup" >&2
        return 1
    fi

    $CLIENT --query "DROP STORAGE POLICY IF EXISTS ${POLICY_NAME}" >/dev/null
}

create_stream()
{
    local stream=$1
    local settings=$2
    $CLIENT --query "
        CREATE STREAM ${stream}
        (
            id uint64,
            p uint8
        )
        ENGINE = MergeTree
        PARTITION BY p
        ORDER BY id
        SETTINGS ${settings}"
}

## One part per row.
insert_parts()
{
    local stream=$1
    local partition=$2
    local first=$3
    local last=$4
    local queries=""
    for ((id = first; id <= last; ++id)); do
        queries+="
            INSERT INTO ${stream} (id, p) VALUES (${id}, ${partition});"
    done
    $CLIENT --multiquery --query "$queries"
}

## expected = comma-separated "<partition>:<active parts>:<rows>" ordered by partition
wait_for_parts()
{
    local stream=$1
    local expected=$2
    local failure=$3
    local actual=""
    for _ in {1..30}; do
        actual=$($CLIENT --query "
            SELECT array_string_concat(group_array(concat(partition, ':', to_string(parts), ':', to_string(rows))), ',')
            FROM (
                SELECT partition, count() AS parts, sum(rows) AS rows
                FROM system.parts
                WHERE database = current_database() AND table = '${stream}' AND active
                GROUP BY partition
                ORDER BY partition)")
        [[ "$actual" == "$expected" ]] && return
        sleep 0.5
    done

    echo "FAIL: ${failure}, got ${actual}"
    exit 1
}

trap cleanup EXIT
cleanup

########################################################################################################
## Regular volume, max_parts_to_merge_at_once = 2.
create_stream "${PARTS_LIMIT_STREAM}" "max_parts_to_merge_at_once = 2"
insert_parts "${PARTS_LIMIT_STREAM}" 1 1 4
insert_parts "${PARTS_LIMIT_STREAM}" 2 5 7
insert_parts "${PARTS_LIMIT_STREAM}" 3 8 10
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:4:4,2:3:3,3:3:3" "expected 4/3/3 unmerged parts"

## OPTIMIZE PARTITION p: one bounded merge per round, other partitions untouched.
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM} PARTITION 1"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:3:4,2:3:3,3:3:3" "expected round 1 of OPTIMIZE PARTITION 1 to merge two parts"
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM} PARTITION 1"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:2:4,2:3:3,3:3:3" "expected round 2 of OPTIMIZE PARTITION 1 to merge two parts"
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM} PARTITION 1"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:1:4,2:3:3,3:3:3" "expected round 3 of OPTIMIZE PARTITION 1 to leave a single part"

## OPTIMIZE PARTITION p FINAL: the whole partition in one go, limit ignored.
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM} PARTITION 2 FINAL"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:1:4,2:1:3,3:3:3" "expected OPTIMIZE PARTITION 2 FINAL to merge all three parts at once"

## OPTIMIZE (no partition): one bounded merge per round; partition 3 is the only one left with a pair.
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM}"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:1:4,2:1:3,3:2:3" "expected round 1 of plain OPTIMIZE to merge two parts of partition 3"
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM}"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:1:4,2:1:3,3:1:3" "expected round 2 of plain OPTIMIZE to merge the last pair of partition 3"

## OPTIMIZE FINAL: every partition in one go, limit ignored.
insert_parts "${PARTS_LIMIT_STREAM}" 1 11 12
insert_parts "${PARTS_LIMIT_STREAM}" 2 13 14
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:3:6,2:3:5,3:1:3" "expected fresh parts in partitions 1 and 2"
$CLIENT --query "OPTIMIZE STREAM ${PARTS_LIMIT_STREAM} FINAL"
wait_for_parts "${PARTS_LIMIT_STREAM}" "1:1:6,2:1:5,3:1:3" "expected OPTIMIZE FINAL to merge every partition at once"

########################################################################################################
## Regular volume, max_bytes_to_merge_at_max_space_in_pool = 1: nothing fits without FINAL.
## Records apply in order, so once the later FINAL on partition 2 is visible the earlier no-op has been applied too.
create_stream "${BYTES_LIMIT_STREAM}" "max_bytes_to_merge_at_max_space_in_pool = 1"
insert_parts "${BYTES_LIMIT_STREAM}" 1 1 3
insert_parts "${BYTES_LIMIT_STREAM}" 2 4 5
wait_for_parts "${BYTES_LIMIT_STREAM}" "1:3:3,2:2:2" "expected 3/2 unmerged parts"

$CLIENT --query "OPTIMIZE STREAM ${BYTES_LIMIT_STREAM} PARTITION 1"
$CLIENT --query "OPTIMIZE STREAM ${BYTES_LIMIT_STREAM}"
$CLIENT --query "OPTIMIZE STREAM ${BYTES_LIMIT_STREAM} PARTITION 2 FINAL"
wait_for_parts "${BYTES_LIMIT_STREAM}" "1:3:3,2:1:2" "expected the byte limit to block OPTIMIZE with and without PARTITION while FINAL merged partition 2"

########################################################################################################
## Single prefer_not_to_merge volume, max_parts_to_merge_at_once = 2.
## Plain OPTIMIZE keeps skipping the volume; OPTIMIZE PARTITION compacts it in bounded rounds; FINAL as usual.
$CLIENT --query "
    CREATE STORAGE POLICY ${POLICY_NAME} AS \$\$
    volumes:
        cold:
            disk: default
            prefer_not_to_merge: true
    \$\$"
create_stream "${NO_MERGE_VOLUME_STREAM}" "storage_policy = '${POLICY_NAME}', max_parts_to_merge_at_once = 2"
insert_parts "${NO_MERGE_VOLUME_STREAM}" 1 1 4
insert_parts "${NO_MERGE_VOLUME_STREAM}" 2 5 7
wait_for_parts "${NO_MERGE_VOLUME_STREAM}" "1:4:4,2:3:3" "expected 4/3 unmerged parts on the no-merge volume"

## Had plain OPTIMIZE merged anything, the two PARTITION 1 rounds below would end at 1:1 or partition 2 at 2:2.
$CLIENT --query "OPTIMIZE STREAM ${NO_MERGE_VOLUME_STREAM}"
$CLIENT --query "OPTIMIZE STREAM ${NO_MERGE_VOLUME_STREAM} PARTITION 1"
wait_for_parts "${NO_MERGE_VOLUME_STREAM}" "1:3:4,2:3:3" "expected plain OPTIMIZE to skip the no-merge volume and round 1 of OPTIMIZE PARTITION 1 to merge two parts"
$CLIENT --query "OPTIMIZE STREAM ${NO_MERGE_VOLUME_STREAM} PARTITION 1"
wait_for_parts "${NO_MERGE_VOLUME_STREAM}" "1:2:4,2:3:3" "expected round 2 of OPTIMIZE PARTITION 1 to merge two parts on the no-merge volume"

$CLIENT --query "OPTIMIZE STREAM ${NO_MERGE_VOLUME_STREAM} PARTITION 2 FINAL"
wait_for_parts "${NO_MERGE_VOLUME_STREAM}" "1:2:4,2:1:3" "expected OPTIMIZE PARTITION 2 FINAL to merge all parts on the no-merge volume"

$CLIENT --query "OPTIMIZE STREAM ${NO_MERGE_VOLUME_STREAM} FINAL"
wait_for_parts "${NO_MERGE_VOLUME_STREAM}" "1:1:4,2:1:3" "expected OPTIMIZE FINAL to merge every partition on the no-merge volume"

echo OK
