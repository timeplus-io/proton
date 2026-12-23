-- Ported from ClickHouse #110632.
-- A valid aggregate_function(max, string) state larger than a single compressed block spans
-- multiple read-buffer refills when read back from a stream. Check that it round-trips
-- unchanged through SingleValueDataString::read - the other tests for that function
-- (02481) only read states that fit into a single buffer.

DROP STREAM IF EXISTS t_single_value_multi_refill;
CREATE STREAM t_single_value_multi_refill (x aggregate_function(max, string));

-- Small compressed blocks guarantee that the 8 MB state spans many refills on read,
-- independent of the default buffer sizes.
INSERT INTO t_single_value_multi_refill (x)
SELECT max_state(materialize(repeat('clickhouse', 800000)))
SETTINGS min_compress_block_size = 65536, max_compress_block_size = 65536;

SELECT sleep(3) FORMAT Null;
SELECT length(max_merge(x)) = 8000000, max_merge(x) = repeat('clickhouse', 800000) FROM table(t_single_value_multi_refill);

DROP STREAM t_single_value_multi_refill;
