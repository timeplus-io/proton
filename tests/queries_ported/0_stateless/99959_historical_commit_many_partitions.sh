#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

CURL="${CLICKHOUSE_CURL} -sS"
[[ -n "${CLICKHOUSE_USER:-}" && -n "${CLICKHOUSE_PASSWORD:-}" ]] \
    && CURL+=" -u ${CLICKHOUSE_USER}:${CLICKHOUSE_PASSWORD}"
CURL+=" ${CLICKHOUSE_URL}"
q() { ${CURL} --data-binary "$1"; }

wait_count() {
    local n
    for _ in $(seq 1 60); do
        n=$(q "SELECT count() FROM table($1)")
        [[ "$n" == "$2" ]] && break
        sleep 1
    done
    echo "$n"
}

for s in 99959_a 99959_b 99959_c; do q "DROP STREAM IF EXISTS $s"; done

q "CREATE STREAM 99959_a (id int64) PARTITION BY id % 256"
q "INSERT INTO 99959_a (id) SELECT number FROM numbers(101)"
q "INSERT INTO 99959_a (id) VALUES (1000)"
echo "101 partitions in one insert: $(wait_count 99959_a 102)"

# Single-partition inserts in one flush window are merged into one commit block
q "CREATE STREAM 99959_b (id int64) PARTITION BY id % 256 SETTINGS flush_threshold_ms=5000"
for i in $(seq 0 149); do q "INSERT INTO 99959_b (id) VALUES ($i)"; done
echo "150 partitions in one commit batch: $(wait_count 99959_b 150)"

# Too-many-parts backpressure still holds the commit back without the partition cap
q "CREATE STREAM 99959_c (id int64) PARTITION BY id % 256 SETTINGS max_parts_in_total=300"
q "SYSTEM STOP MERGES 99959_c"
q "INSERT INTO 99959_c (id) SELECT number FROM numbers(256)"
echo "first 256-partition insert: $(wait_count 99959_c 256)"
q "INSERT INTO 99959_c (id) SELECT number FROM numbers(256)"
echo "second 256-partition insert: $(wait_count 99959_c 512)"
q "INSERT INTO 99959_c (id) SELECT number FROM numbers(256)"
sleep 6
echo "third insert held back by max_parts_in_total: $(q "SELECT count() FROM table(99959_c)")"

for s in 99959_a 99959_b 99959_c; do q "DROP STREAM $s"; done
