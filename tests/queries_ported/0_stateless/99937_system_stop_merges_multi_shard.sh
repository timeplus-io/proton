#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

STREAM="${CLICKHOUSE_DATABASE}.stop_merges_99937"
CLIENT="$CLICKHOUSE_CLIENT"

cleanup()
{
    $CLIENT --query "DROP STREAM IF EXISTS ${STREAM} SYNC" >/dev/null 2>&1 || true
}

## Parts of shard N live under .../store/<uuid>/<N>/<part_name>/.
per_shard_parts()
{
    $CLIENT --query "
        SELECT group_array(concat(shard, ':', to_string(cnt)))
        FROM (
            SELECT extract(path, '/([0-9]+)/[^/]+/\$') AS shard, count() AS cnt
            FROM system.parts
            WHERE database = '${CLICKHOUSE_DATABASE}' AND table = 'stop_merges_99937' AND active
            GROUP BY shard
            ORDER BY shard)"
}

wait_for_per_shard_parts()
{
    local expected=$1
    local failure=$2
    local actual=""
    for _ in {1..20}; do
        actual=$(per_shard_parts)
        [[ "$actual" == "$expected" ]] && return
        sleep 0.5
    done

    echo "FAIL: ${failure}, got ${actual}"
    exit 1
}

trap cleanup EXIT
cleanup

## A short flush threshold makes every insert land as its own part without a
## round-trip to check the row count, keeping the case cheap to run.
$CLIENT --multiquery --query "
    CREATE STREAM ${STREAM} (id uint64) SETTINGS shards = 2, flush_threshold_ms = 10;
    SYSTEM STOP MERGES ${STREAM};"

for i in {1..4}; do
    $CLIENT --query "INSERT INTO ${STREAM} (id) SELECT number FROM numbers(10)"
    sleep 0.5
done
wait_for_per_shard_parts "['0:2','1:2']" "expected one part per insert on each shard"

## OPTIMIZE is broadcast to every shard, so any shard not covered by the action
## lock would compact its parts right here instead of refusing the merge.
$CLIENT --query "OPTIMIZE STREAM ${STREAM} FINAL"
sleep 5
wait_for_per_shard_parts "['0:2','1:2']" "expected STOP MERGES to freeze every shard"

$CLIENT --multiquery --query "
    SYSTEM START MERGES ${STREAM};
    OPTIMIZE STREAM ${STREAM} FINAL;"
wait_for_per_shard_parts "['0:1','1:1']" "expected both shards to merge after START MERGES"

echo OK
