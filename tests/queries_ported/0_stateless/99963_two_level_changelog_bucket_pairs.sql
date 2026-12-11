DROP VIEW IF EXISTS 99963_changes;
DROP STREAM IF EXISTS 99963_output;
DROP STREAM IF EXISTS 99963_input;

CREATE STREAM 99963_input(lane uint8, k uint32) SETTINGS shards = 2, sharding_expr = 'to_int(lane)';
CREATE STREAM 99963_output(k uint32, c uint64, _tp_delta int8, block_id uint64) SETTINGS flush_threshold_count = 1;

-- Record the actual output chunk boundaries before inserting into the sink.
CREATE MATERIALIZED VIEW 99963_changes INTO 99963_output AS
SELECT k, c, _tp_delta, block_number() AS block_id
FROM
(
    SELECT k, count() AS c, _tp_delta
    FROM 99963_input
    GROUP BY k
    EMIT CHANGELOG PERIODIC 500ms
)
SETTINGS default_hash_table = 'memory', group_by_two_level_threshold = 1;

SELECT sleep(2) FORMAT Null;
INSERT INTO 99963_input(lane, k) SELECT number % 2, number FROM numbers(64);
SELECT sleep(2) FORMAT Null;
INSERT INTO 99963_input(lane, k) SELECT number % 2, number FROM numbers(32, 64);
SELECT sleep(3) FORMAT Null;

-- Keys 32..63 update while 64..95 appear for the first time. A replacement
-- must immediately follow its retract even when some buckets only insert.
SELECT
    count(),
    count_if(initial = 1),
    count_if(k >= 32 AND k < 64 AND retract = 1 AND replacement = 1),
    count_if(retract + replacement > 0),
    uniq_exact_if(retract_block, retract = 1) > 1,
    count_if(retract = 1 AND replacement_block = retract_block + 1)
FROM
(
    SELECT
        k,
        count_if(c = 1 AND _tp_delta = 1) AS initial,
        count_if(c = 1 AND _tp_delta = -1) AS retract,
        count_if(c = 2 AND _tp_delta = 1) AS replacement,
        max_if(block_id, _tp_delta = -1) AS retract_block,
        max_if(block_id, c = 2 AND _tp_delta = 1) AS replacement_block
    FROM table(99963_output)
    GROUP BY k
);

DROP VIEW 99963_changes;
DROP STREAM 99963_output;
DROP STREAM 99963_input;
