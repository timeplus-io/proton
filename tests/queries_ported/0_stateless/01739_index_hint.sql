DROP STREAM IF EXISTS tbl;

CREATE STREAM tbl (p int64, t int64, f float64)
ENGINE = MergeTree PARTITION BY p ORDER BY t SETTINGS index_granularity = 1;

INSERT INTO tbl SELECT number / 4, number, 0 FROM numbers(16);

SELECT * FROM tbl WHERE index_hint(t = 1) ORDER BY t;
SELECT * FROM tbl WHERE index_hint(t IN (SELECT to_int64(number) + 2 FROM numbers(3))) ORDER BY t;
SELECT * FROM tbl WHERE index_hint(p = 2) ORDER BY t;
SELECT * FROM tbl WHERE index_hint(p IN (SELECT to_int64(number) - 2 FROM numbers(3))) ORDER BY t;

DROP STREAM tbl;
