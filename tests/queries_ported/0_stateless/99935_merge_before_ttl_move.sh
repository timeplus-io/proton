#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

DB_NAME="${CLICKHOUSE_DATABASE}_99935"
DISK_NAME="d_99935_${CLICKHOUSE_DATABASE}"
POLICY_NAME="p_99935_${CLICKHOUSE_DATABASE}"
CLIENT="$CLICKHOUSE_CLIENT"
STREAMS=(ttl_move_merge ttl_move_to_disk_merge ttl_move_without_merge ttl_move_zero_merge_bytes ttl_delete_and_move ttl_move_reserve_fallback ttl_move_grace_hold ttl_move_grace_release ttl_move_grace_disk_pressure)

cleanup()
{
    for stream in "${STREAMS[@]}"; do
        $CLIENT --query "DROP STREAM IF EXISTS ${DB_NAME}.${stream} SYNC" >/dev/null 2>&1 || true
    done
    $CLIENT --query "DROP DATABASE IF EXISTS ${DB_NAME} CASCADE" >/dev/null 2>&1 || true

    policy_references=1
    for _ in {1..20}; do
        policy_references=$($CLIENT --query "
            SELECT count()
            FROM system.storage_policies
            WHERE policy_name LIKE '${POLICY_NAME}%' AND used_by LIKE '%${DB_NAME}.%'" 2>/dev/null || echo 1)
        [[ "$policy_references" == "0" ]] && break
        sleep 0.5
    done

    if [[ "$policy_references" != "0" ]]; then
        echo "FAIL: storage policy ${POLICY_NAME} is still referenced after cleanup" >&2
        return 1
    fi

    $CLIENT --query "DROP STORAGE POLICY IF EXISTS ${POLICY_NAME}_capped" >/dev/null
    $CLIENT --query "DROP STORAGE POLICY IF EXISTS ${POLICY_NAME}_pressure" >/dev/null
    $CLIENT --query "DROP STORAGE POLICY IF EXISTS ${POLICY_NAME}" >/dev/null
    $CLIENT --query "DROP DISK IF EXISTS ${DISK_NAME}" >/dev/null
}

create_stream()
{
    local stream=$1
    local ttl=$2
    local settings=$3
    local policy=${4:-$POLICY_NAME}
    $CLIENT --query "
        CREATE STREAM ${DB_NAME}.${stream}
        (
            id uint64,
            event_time datetime('UTC')
        )
        ENGINE = MergeTree
        PARTITION BY to_YYYYMMDD(event_time)
        ORDER BY id
        TTL ${ttl}
        SETTINGS storage_policy = '${policy}', ${settings}"
}

insert_parts()
{
    local stream=$1
    local first=$2
    local last=$3
    local queries=""
    for ((id = first; id <= last; ++id)); do
        queries+="
            INSERT INTO ${DB_NAME}.${stream} (id, event_time)
            VALUES (${id}, now() - interval 1 day);"
    done
    $CLIENT --multiquery --query "$queries"
}

wait_for_parts()
{
    local stream=$1
    local expected=$2
    local failure=$3
    local actual=""
    for _ in {1..20}; do
        actual=$($CLIENT --query "
            SELECT concat(to_string(count()), ':', to_string(sum(rows)), ':', any(disk_name))
            FROM system.parts
            WHERE database = '${DB_NAME}' AND table = '${stream}' AND active")
        [[ "$actual" == "$expected" ]] && return
        sleep 0.5
    done

    echo "FAIL: ${failure}, got ${actual}"
    exit 1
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

CUSTOM_DISK_PATH="${CUSTOM_DISK_BASE%/}/${DISK_NAME}/"
$CLIENT --multiquery --query "
    CREATE DATABASE ${DB_NAME};
    CREATE DISK ${DISK_NAME} disk(type = local, path = '${CUSTOM_DISK_PATH}');
    CREATE STORAGE POLICY ${POLICY_NAME} AS \$\$
    volumes:
        hot:
            disk: default
            volume_priority: 1
        cold:
            disk: ${DISK_NAME}
            prefer_not_to_merge: true
            perform_ttl_move_on_insert: false
            volume_priority: 2
    move_factor: 0.0
    \$\$;"

move_ttl="event_time + interval 1 second TO VOLUME 'cold'"

create_stream ttl_move_merge "$move_ttl" "max_parts_to_merge_at_once = 2, ttl_move_grace_seconds = 0"
$CLIENT --multiquery --query "
    SYSTEM STOP MOVES ${DB_NAME}.ttl_move_merge;
    SYSTEM STOP MERGES ${DB_NAME}.ttl_move_merge;"
insert_parts ttl_move_merge 1 5
wait_for_parts ttl_move_merge "5:5:default" "expected five unmerged hot parts while preparing the race"
$CLIENT --multiquery --query "
    SYSTEM START MERGES ${DB_NAME}.ttl_move_merge;
    SYSTEM START MOVES ${DB_NAME}.ttl_move_merge;"
wait_for_parts ttl_move_merge "1:5:${DISK_NAME}" "expected five parts to merge into one before moving"

create_stream ttl_move_to_disk_merge "event_time + interval 1 second TO DISK '${DISK_NAME}'" "max_parts_to_merge_at_once = 2, ttl_move_grace_seconds = 0"
$CLIENT --multiquery --query "
    SYSTEM STOP MOVES ${DB_NAME}.ttl_move_to_disk_merge;
    SYSTEM STOP MERGES ${DB_NAME}.ttl_move_to_disk_merge;"
insert_parts ttl_move_to_disk_merge 1 5
wait_for_parts ttl_move_to_disk_merge "5:5:default" "expected five unmerged hot parts before the TO DISK race"
$CLIENT --multiquery --query "
    SYSTEM START MERGES ${DB_NAME}.ttl_move_to_disk_merge;
    SYSTEM START MOVES ${DB_NAME}.ttl_move_to_disk_merge;"
wait_for_parts ttl_move_to_disk_merge "1:5:${DISK_NAME}" "expected five parts to merge into one before the TO DISK move"

create_stream ttl_move_without_merge "$move_ttl" "max_parts_to_merge_at_once = 2"
$CLIENT --multiquery --query "
    SYSTEM STOP MOVES ${DB_NAME}.ttl_move_without_merge;
    SYSTEM STOP MERGES ${DB_NAME}.ttl_move_without_merge;"
insert_parts ttl_move_without_merge 1 3
$CLIENT --query "SYSTEM START MOVES ${DB_NAME}.ttl_move_without_merge"
wait_for_parts ttl_move_without_merge "3:3:${DISK_NAME}" "expected stopped merges to let all three parts move"

create_stream ttl_move_zero_merge_bytes "$move_ttl" \
    "max_parts_to_merge_at_once = 2, max_bytes_to_merge_at_max_space_in_pool = 0"
$CLIENT --query "SYSTEM STOP MOVES ${DB_NAME}.ttl_move_zero_merge_bytes"
insert_parts ttl_move_zero_merge_bytes 1 3
$CLIENT --query "SYSTEM START MOVES ${DB_NAME}.ttl_move_zero_merge_bytes"
wait_for_parts ttl_move_zero_merge_bytes "3:3:${DISK_NAME}" "expected zero merge-byte limit to let all three parts move"

delete_and_move_ttl="event_time + interval 1 second DELETE WHERE id = 0, ${move_ttl}"
create_stream ttl_delete_and_move "$delete_and_move_ttl" "max_parts_to_merge_at_once = 2, ttl_move_grace_seconds = 0"
$CLIENT --multiquery --query "
    SYSTEM STOP MOVES ${DB_NAME}.ttl_delete_and_move;
    SYSTEM STOP MERGES ${DB_NAME}.ttl_delete_and_move;
    INSERT INTO ${DB_NAME}.ttl_delete_and_move (id, event_time)
        VALUES (0, now() - interval 1 day)(1, now() - interval 1 day);"
insert_parts ttl_delete_and_move 2 5
$CLIENT --multiquery --query "
    SYSTEM START MERGES ${DB_NAME}.ttl_delete_and_move;
    SYSTEM START MOVES ${DB_NAME}.ttl_delete_and_move;"
wait_for_parts ttl_delete_and_move "1:5:${DISK_NAME}" "expected DELETE TTL result to keep compacting before move"

## A lone expired part that was just written (or just merged) waits ttl_move_grace_seconds
## for a merge partner instead of streaming to the no-merge volume one insert at a time.
create_stream ttl_move_grace_hold "$move_ttl" "max_parts_to_merge_at_once = 2, ttl_move_grace_seconds = 1000"
insert_parts ttl_move_grace_hold 1 1
sleep 3
wait_for_parts ttl_move_grace_hold "1:1:default" "expected a fresh lone expired part to stay on the hot volume"
insert_parts ttl_move_grace_hold 2 2
wait_for_parts ttl_move_grace_hold "1:2:default" "expected the pair to merge and the fresh merged part to stay on the hot volume"

create_stream ttl_move_grace_release "$move_ttl" "max_parts_to_merge_at_once = 2, ttl_move_grace_seconds = 2"
insert_parts ttl_move_grace_release 1 1
wait_for_parts ttl_move_grace_release "1:1:${DISK_NAME}" "expected a lone expired part to move once the grace period passed"

## A held part must still be evacuated by disk-pressure moves (move_factor).
$CLIENT --query "
    CREATE STORAGE POLICY ${POLICY_NAME}_pressure AS \$\$
    volumes:
        hot:
            disk: default
            volume_priority: 1
        cold:
            disk: ${DISK_NAME}
            prefer_not_to_merge: true
            perform_ttl_move_on_insert: false
            volume_priority: 2
    move_factor: 1.0
    \$\$"
create_stream ttl_move_grace_disk_pressure "$move_ttl" "ttl_move_grace_seconds = 1000" "${POLICY_NAME}_pressure"
insert_parts ttl_move_grace_disk_pressure 1 1
wait_for_parts ttl_move_grace_disk_pressure "1:1:${DISK_NAME}" "expected disk pressure to move a held expired part"

## Merged size (~2.9 MB) exceeds the hot cap while single-part inserts stay under it
## (reservations are floored at 1 MB), so the merge reservation must fall back past
## the source volume instead of stalling on NOT_ENOUGH_SPACE.
$CLIENT --query "
    CREATE STORAGE POLICY ${POLICY_NAME}_capped AS \$\$
    volumes:
        hot:
            disk: default
            max_data_part_size_bytes: 2097152
            volume_priority: 1
        cold:
            disk: ${DISK_NAME}
            prefer_not_to_merge: true
            perform_ttl_move_on_insert: false
            volume_priority: 2
    move_factor: 0.0
    \$\$"
create_stream ttl_move_reserve_fallback "$move_ttl" "ttl_move_grace_seconds = 0" "${POLICY_NAME}_capped"
$CLIENT --multiquery --query "
    SYSTEM STOP MOVES ${DB_NAME}.ttl_move_reserve_fallback;
    SYSTEM STOP MERGES ${DB_NAME}.ttl_move_reserve_fallback;"
for _ in {1..6}; do
    $CLIENT --query "
        INSERT INTO ${DB_NAME}.ttl_move_reserve_fallback (id, event_time)
        SELECT rand64(), now() - interval 1 day FROM numbers(60000)"
done
wait_for_parts ttl_move_reserve_fallback "6:360000:default" "expected six capped hot parts before the reservation fallback race"
$CLIENT --multiquery --query "
    SYSTEM START MERGES ${DB_NAME}.ttl_move_reserve_fallback;
    SYSTEM START MOVES ${DB_NAME}.ttl_move_reserve_fallback;"
wait_for_parts ttl_move_reserve_fallback "1:360000:${DISK_NAME}" "expected merge reservation to fall back to the cold volume"

echo OK
