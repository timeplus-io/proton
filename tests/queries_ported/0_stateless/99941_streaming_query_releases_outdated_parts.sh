#!/usr/bin/env bash
# Tags: no-parallel

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

CLIENT="$CLICKHOUSE_CLIENT"
BG_PID=""

stop_bg()
{
    [[ -n "$BG_PID" ]] && kill "$BG_PID" 2>/dev/null && wait "$BG_PID" 2>/dev/null || true
    BG_PID=""
}
trap stop_bg EXIT

wait_for()
{
    local expected=$1 query=$2
    for _ in {1..120}; do
        [[ "$($CLIENT --query "$query")" == "$expected" ]] && return 0
        sleep 0.25
    done
    return 1
}

# $3 = rows the streaming query must have emitted before the parts get merged (0 = no backfill expected)
# $4 = extra column-list DDL (e.g. a skip index), $5 = WHERE clause for the streaming query
run_case()
{
    local name=$1 settings=$2 min_rows=${3:-0} ddl_extra=${4:-} where=${5:-}
    local stream="parts_release_99941_${name}" out="${CLICKHOUSE_TMP}/99941_${name}.out" query_id="99941_${name}_${CLICKHOUSE_DATABASE}"
    local parts_where="database = current_database() AND table = '${stream}'"
    local n rows=0

    $CLIENT --query "DROP STREAM IF EXISTS ${stream} SYNC"
    $CLIENT --query "CREATE STREAM ${stream} (i int${ddl_extra}) SETTINGS old_parts_lifetime = 1"

    # Each insert waits for its own part to land so the inserts are not batched into one part
    for n in 1 2; do
    $CLIENT --query "INSERT INTO ${stream} (i) SELECT number FROM numbers(1000)"
        wait_for "$n" "SELECT count() FROM system.parts WHERE ${parts_where} AND active"
    done
    echo "${name}: active parts before optimize ${n}"

    $CLIENT --query_id "$query_id" --query "SELECT i FROM ${stream} ${where} SETTINGS ${settings}" > "$out" 2>&1 &
    BG_PID=$!
    wait_for 1 "SELECT count() FROM system.processes WHERE query_id = '${query_id}'"
    if (( min_rows )); then
        for _ in {1..120}; do
            rows=$(grep -c '' "$out")
            (( rows >= min_rows )) && break
            sleep 0.25
        done
        echo "${name}: backfilled rows ${rows}"
    fi

    $CLIENT --query "OPTIMIZE STREAM ${stream} FINAL"
    if wait_for 0 "SELECT count() FROM system.parts WHERE ${parts_where} AND NOT active"; then
        echo "${name}: outdated parts released while the streaming query is still running"
    else
        echo "${name}: outdated parts still pinned:"
        $CLIENT --query "SELECT name, removal_state FROM system.parts WHERE ${parts_where} AND NOT active ORDER BY name"
    fi

    stop_bg
    rm -f "$out"
    $CLIENT --query "DROP STREAM IF EXISTS ${stream} SYNC"
}

run_case backfill "seek_to = 'earliest'" 2000
run_case plain "enable_backfill_from_historical_store = 0"
# Deferred skip-index evaluation keeps its own per-part ranges next to the read pool
# (OSS has no skip indexes for now) run_case skip_index "seek_to = 'earliest', use_skip_indexes_on_data_read = 1" 2000 ", INDEX idx_i i TYPE minmax GRANULARITY 1" "WHERE i >= 0"
