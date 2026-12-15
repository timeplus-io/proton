#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# HTTP instead of the client: client startup would dominate the many short rounds below
CURL="${CLICKHOUSE_CURL} -sS"
[[ -n "${CLICKHOUSE_USER:-}" && -n "${CLICKHOUSE_PASSWORD:-}" ]] \
    && CURL+=" -u ${CLICKHOUSE_USER}:${CLICKHOUSE_PASSWORD}"
CURL+=" ${CLICKHOUSE_URL}"
q() { ${CURL} --data-binary "$1"; }

mv_query="SELECT id, count() AS c FROM 99955_source GROUP BY id"
create_mv="CREATE MATERIALIZED VIEW 99955_mv INTO 99955_target AS $mv_query"

q "DROP VIEW IF EXISTS 99955_mv"
q "DROP STREAM IF EXISTS 99955_target"
q "DROP STREAM IF EXISTS 99955_source"
q "CREATE STREAM 99955_source(id string, v int32)"
q "CREATE STREAM 99955_target(id string, c uint64)"

# ALTER MODIFY QUERY and SYSTEM PAUSE stop the pipeline from an async checkpoint callback, which races with the DROP
for _ in $(seq 1 20); do
    q "$create_mv"
    sleep 1
    q "ALTER VIEW 99955_mv MODIFY QUERY $mv_query"
    q "DROP VIEW 99955_mv"
done
q "SELECT 'alter'"

for _ in $(seq 1 20); do
    q "$create_mv"
    sleep 0.5
    q "SYSTEM PAUSE MATERIALIZED VIEW 99955_mv" >/dev/null &
    q "DROP VIEW 99955_mv"
    wait
done
q "SELECT 'pause'"

q "$create_mv"
q "KILL QUERY WHERE query_id LIKE '.mv-%' AND query LIKE '%99955_source%' SYNC" >/dev/null
q "SELECT 'kill'"
q "DROP VIEW 99955_mv"

q "DROP STREAM IF EXISTS 99955_target"
q "DROP STREAM IF EXISTS 99955_source"
