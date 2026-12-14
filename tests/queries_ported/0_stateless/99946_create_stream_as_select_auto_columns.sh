#!/usr/bin/env bash
# CREATE STREAM ... AS (SELECT ...) must succeed when the SELECT does not project the
# auto-added _tp_time/_tp_sn columns: the fill INSERT has to list only the SELECT columns.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -euo pipefail

CLIENT="$CLICKHOUSE_CLIENT"

wait_for_rows()
{
    local stream=$1 expected=$2 rows=0
    for _ in {1..60}; do
        rows=$($CLIENT --query "SELECT count() FROM table(${stream})")
        [[ "$rows" == "$expected" ]] && break
        sleep 0.5
    done
    echo "${stream} rows: ${rows}"
}

$CLIENT --multiquery --query "
DROP STREAM IF EXISTS 99946_src;
DROP STREAM IF EXISTS 99946_dst_empty;
DROP STREAM IF EXISTS 99946_dst_copy;
DROP STREAM IF EXISTS 99946_declared;
DROP STREAM IF EXISTS 99946_sel_time;
DROP STREAM IF EXISTS 99946_tz_src;
DROP STREAM IF EXISTS 99946_tz_dst;

CREATE STREAM 99946_src(id int32, v string);
INSERT INTO 99946_src(id, v) VALUES (1, 'a')(2, 'b')(3, 'c');
"
wait_for_rows 99946_src 3

$CLIENT --multiquery --query "
SELECT 'append stream, empty fill';
CREATE STREAM 99946_dst_empty AS (SELECT id FROM table(99946_src) LIMIT 0);
SELECT name, type, default_expression FROM system.columns WHERE database = current_database() AND table = '99946_dst_empty' ORDER BY position;
SELECT count() FROM table(99946_dst_empty);

SELECT 'append stream, copy rows';
CREATE STREAM 99946_dst_copy AS (SELECT id, v FROM table(99946_src));
"
wait_for_rows 99946_dst_copy 3
$CLIENT --multiquery --query "
SELECT id, v, _tp_time > to_datetime64('2000-01-01 00:00:00', 3) FROM table(99946_dst_copy) ORDER BY id;

SELECT 'declared columns, positional fill';
CREATE STREAM 99946_declared (k int32, s string) AS (SELECT number, 'n' || to_string(number) FROM numbers(2));
SELECT name, type FROM system.columns WHERE database = current_database() AND table = '99946_declared' ORDER BY position;
"
wait_for_rows 99946_declared 2
$CLIENT --query "SELECT k, s, _tp_time > to_datetime64('2000-01-01 00:00:00', 3) FROM table(99946_declared) ORDER BY k"

$CLIENT --multiquery --query "
SELECT '_tp_time projected by the select keeps the default of the auto-added column';
CREATE STREAM 99946_sel_time AS (SELECT id, _tp_time FROM table(99946_src) LIMIT 0);
SELECT name, type, default_expression FROM system.columns WHERE database = current_database() AND table = '99946_sel_time' ORDER BY position;

SELECT 'the restored default follows the scale and timezone of the projected column';
CREATE STREAM 99946_tz_src (id int32, _tp_time datetime64(6, 'Asia/Shanghai'));
CREATE STREAM 99946_tz_dst AS (SELECT id, _tp_time FROM table(99946_tz_src) LIMIT 0);
SELECT name, type, default_expression FROM system.columns WHERE database = current_database() AND table = '99946_tz_dst' ORDER BY position;

SELECT 'an explicitly declared _tp_time is left as written';
SELECT name, type, default_expression FROM system.columns WHERE database = current_database() AND table = '99946_tz_src' ORDER BY position;

INSERT INTO 99946_sel_time(id) VALUES (7);
"
wait_for_rows 99946_sel_time 1
$CLIENT --query "SELECT id, _tp_time > to_datetime64('2000-01-01 00:00:00', 3) FROM table(99946_sel_time)"

$CLIENT --multiquery --query "
DROP STREAM 99946_tz_dst;
DROP STREAM 99946_tz_src;
DROP STREAM 99946_sel_time;
DROP STREAM 99946_declared;
DROP STREAM 99946_dst_copy;
DROP STREAM 99946_dst_empty;
DROP STREAM 99946_src;
"
