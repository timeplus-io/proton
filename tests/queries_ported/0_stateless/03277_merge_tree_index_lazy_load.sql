-- Validate the MergeTree setting `primary_key_lazy_load`.
-- When 1 (default) a part's primary key index is not loaded at ATTACH/startup;
-- it is loaded lazily on first use. When 0 it is loaded eagerly at load time.
-- Residency is observed via system.parts.primary_key_bytes_in_memory
-- (0 = not resident, > 0 = resident). Assert the boolean so the reference is
-- stable across exact byte counts.

-- lazy = 1 (default): index must NOT be resident right after ATTACH.
DROP STREAM IF EXISTS t_index_lazy_load;

CREATE STREAM t_index_lazy_load (a uint64)
Engine=MergeTree ORDER BY a
SETTINGS index_granularity = 4, index_granularity_bytes = '10M', primary_key_lazy_load = 1;

INSERT INTO t_index_lazy_load(a) SELECT number FROM numbers(15);

DETACH STREAM t_index_lazy_load;
ATTACH STREAM t_index_lazy_load;

-- Not requested yet -> not loaded.
SELECT 'lazy=1 after attach, resident>0', primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_lazy_load';

-- A primary-key query forces getIndex(); the index must then be resident.
SELECT count() FROM t_index_lazy_load WHERE a >= 10 SETTINGS query_mode = 'table';

SELECT 'lazy=1 after pk query, resident>0', primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_lazy_load';

DROP STREAM t_index_lazy_load;

-- lazy = 0: index must be resident eagerly, right after ATTACH.
DROP STREAM IF EXISTS t_index_eager_load;

CREATE STREAM t_index_eager_load (a uint64)
Engine=MergeTree ORDER BY a
SETTINGS index_granularity = 4, index_granularity_bytes = '10M', primary_key_lazy_load = 0;

INSERT INTO t_index_eager_load(a) SELECT number FROM numbers(15);

DETACH STREAM t_index_eager_load;
ATTACH STREAM t_index_eager_load;

SELECT 'lazy=0 after attach, resident>0', primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_eager_load';

-- A nonzero budget forces lazy loading even when the index would fit.
ALTER STREAM t_index_eager_load MODIFY SETTING primary_key_cache_max_bytes = 1048576;
DETACH STREAM t_index_eager_load;
ATTACH STREAM t_index_eager_load;

SELECT 'lazy=0 with budget after attach, resident>0', primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_eager_load' AND active;

DROP STREAM t_index_eager_load;

-- WAL recovery must restore in-memory parts and their indexes under a bounded
-- cache. These indexes have no file to reload.
DROP STREAM IF EXISTS t_index_in_memory_cache;

CREATE STREAM t_index_in_memory_cache (p uint8, a uint64)
Engine=MergeTree PARTITION BY p ORDER BY a
SETTINGS
    index_granularity = 1,
    min_rows_for_compact_part = 1000,
    min_rows_for_wide_part = 2000,
    in_memory_parts_enable_wal = 1,
    primary_key_lazy_load = 1,
    primary_key_cache_max_bytes = 1;

INSERT INTO t_index_in_memory_cache SELECT 1, number FROM numbers(4);
INSERT INTO t_index_in_memory_cache SELECT 2, number FROM numbers(4);

DETACH STREAM t_index_in_memory_cache;
ATTACH STREAM t_index_in_memory_cache;

SELECT 'bounded after WAL recovery', count(), count_if(part_type = 'InMemory' AND primary_key_bytes_in_memory > 0)
FROM system.parts
WHERE database = current_database() AND table = 't_index_in_memory_cache' AND active;

SELECT count() FROM t_index_in_memory_cache WHERE p = 1 AND a >= 2 SETTINGS query_mode = 'table';
SELECT count() FROM t_index_in_memory_cache WHERE p = 2 AND a >= 2 SETTINGS query_mode = 'table';

DROP STREAM t_index_in_memory_cache;

-- A configured memory limit releases least-recently-used part index references
-- (memory frees when the last holder lets go). The limit is intentionally smaller
-- than one index so each new PK access evicts the previously accessed part, while
-- the loading part's own index stays resident.
DROP STREAM IF EXISTS t_index_bounded_cache;

CREATE STREAM t_index_bounded_cache (p uint8, a uint64)
Engine=MergeTree PARTITION BY p ORDER BY a
SETTINGS
    index_granularity = 1,
    index_granularity_bytes = '10M',
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    primary_key_lazy_load = 1,
    primary_key_cache_max_bytes = 1;

INSERT INTO t_index_bounded_cache SELECT 1, number FROM numbers(4);
INSERT INTO t_index_bounded_cache SELECT 2, number FROM numbers(4);

DETACH STREAM t_index_bounded_cache;
ATTACH STREAM t_index_bounded_cache;

SELECT 'bounded disk part type', any(part_type)
FROM system.parts
WHERE database = current_database() AND table = 't_index_bounded_cache' AND active;

SELECT 'bounded after attach loaded parts', count()
FROM system.parts
WHERE database = current_database()
    AND table = 't_index_bounded_cache'
    AND active
    AND primary_key_bytes_in_memory > 0;

-- Partition pruning alone must not load the primary index.
SELECT count() FROM t_index_bounded_cache WHERE p = 1 SETTINGS query_mode = 'table';

SELECT 'bounded after non-pk query loaded parts', count()
FROM system.parts
WHERE database = current_database()
    AND table = 't_index_bounded_cache'
    AND active
    AND primary_key_bytes_in_memory > 0;

SELECT count() FROM t_index_bounded_cache WHERE p = 1 AND a >= 2 SETTINGS query_mode = 'table';
SELECT partition, primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_bounded_cache' AND active
ORDER BY partition;

SELECT count() FROM t_index_bounded_cache WHERE p = 2 AND a >= 2 SETTINGS query_mode = 'table';
SELECT partition, primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_bounded_cache' AND active
ORDER BY partition;

-- Reloading the evicted part must work and should evict the other part.
SELECT count() FROM t_index_bounded_cache WHERE p = 1 AND a >= 2 SETTINGS query_mode = 'table';
SELECT partition, primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_bounded_cache' AND active
ORDER BY partition;

DROP STREAM t_index_bounded_cache;

-- A mutated part shares the source part's index columns to avoid reloading them.
-- The shared copy is accounted once, stays alive until every sharing part releases
-- its reference, and after a restart each part reloads its own hardlinked
-- primary.idx under normal accounting.
DROP STREAM IF EXISTS t_index_mutation_cache;

CREATE STREAM t_index_mutation_cache (a uint64, s uint64)
Engine=MergeTree ORDER BY a
SETTINGS
    index_granularity = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    primary_key_lazy_load = 1,
    primary_key_cache_max_bytes = 1;

INSERT INTO t_index_mutation_cache SELECT number, 0 FROM numbers(4);

ALTER STREAM t_index_mutation_cache UPDATE s = 1 WHERE a >= 2 SETTINGS mutations_sync = 1;

SELECT 'mutated loaded parts', count()
FROM system.parts
WHERE database = current_database() AND table = 't_index_mutation_cache' AND active
    AND primary_key_bytes_in_memory > 0;

SELECT count() FROM t_index_mutation_cache WHERE a >= 2 AND s = 1 SETTINGS query_mode = 'table';

SELECT 'mutated after pk query loaded parts', count()
FROM system.parts
WHERE database = current_database() AND table = 't_index_mutation_cache' AND active
    AND primary_key_bytes_in_memory > 0;

DETACH STREAM t_index_mutation_cache;
ATTACH STREAM t_index_mutation_cache;

SELECT 'mutated after attach loaded parts', count()
FROM system.parts
WHERE database = current_database() AND table = 't_index_mutation_cache' AND active
    AND primary_key_bytes_in_memory > 0;

SELECT count() FROM t_index_mutation_cache WHERE a >= 2 AND s = 1 SETTINGS query_mode = 'table';

SELECT 'mutated after reload loaded parts', count()
FROM system.parts
WHERE database = current_database() AND table = 't_index_mutation_cache' AND active
    AND primary_key_bytes_in_memory > 0;

DROP STREAM t_index_mutation_cache;

-- An index shared between a mutated part and its outdated source cannot be freed by
-- releasing a single reference. A later load-triggered eviction releases every
-- unpinned reference, so the shared memory is reclaimed. Only the final state is
-- probed: intermediate residency depends on mutation task interleaving.
DROP STREAM IF EXISTS t_index_shared_eviction;

CREATE STREAM t_index_shared_eviction (p uint8, a uint64, s uint64)
Engine=MergeTree PARTITION BY p ORDER BY a
SETTINGS
    index_granularity = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    primary_key_lazy_load = 1,
    primary_key_cache_max_bytes = 1;

INSERT INTO t_index_shared_eviction SELECT 1, number, 0 FROM numbers(4);
INSERT INTO t_index_shared_eviction SELECT 2, number, 0 FROM numbers(4);

ALTER STREAM t_index_shared_eviction UPDATE s = 1 WHERE a >= 0 SETTINGS mutations_sync = 1;

INSERT INTO t_index_shared_eviction SELECT 3, number, 0 FROM numbers(4);
SELECT count() FROM t_index_shared_eviction WHERE p = 3 AND a >= 2 SETTINGS query_mode = 'table';

SELECT 'shared eviction', partition, primary_key_bytes_in_memory > 0
FROM system.parts
WHERE database = current_database() AND table = 't_index_shared_eviction' AND active
ORDER BY partition;

DROP STREAM t_index_shared_eviction;

-- A nonzero budget forces lazy loading on attach, even with lazy loading disabled.
-- Indexes built by inserts and indexes loaded by queries still obey the cache policy.
DROP STREAM IF EXISTS t_index_eager_bounded_cache;

CREATE STREAM t_index_eager_bounded_cache (p uint8, a uint64)
Engine=MergeTree PARTITION BY p ORDER BY a
SETTINGS
    index_granularity = 1,
    min_bytes_for_wide_part = 0,
    min_rows_for_wide_part = 0,
    primary_key_lazy_load = 0,
    primary_key_cache_max_bytes = 1;

INSERT INTO t_index_eager_bounded_cache SELECT 1, number FROM numbers(4);
INSERT INTO t_index_eager_bounded_cache SELECT 2, number FROM numbers(4);

SELECT 'eager bounded loaded parts', count()
FROM system.parts
WHERE database = current_database() AND table = 't_index_eager_bounded_cache' AND active
    AND primary_key_bytes_in_memory > 0;

-- Each index exceeds the tiny budget. ATTACH must defer both loads and complete.
DETACH STREAM t_index_eager_bounded_cache;
ATTACH STREAM t_index_eager_bounded_cache;

SELECT 'eager bounded after attach', count(), count_if(primary_key_bytes_in_memory > 0)
FROM system.parts
WHERE database = current_database() AND table = 't_index_eager_bounded_cache' AND active;

SELECT count() FROM t_index_eager_bounded_cache WHERE p = 1 AND a >= 2 SETTINGS query_mode = 'table';
SELECT count() FROM t_index_eager_bounded_cache WHERE p = 2 AND a >= 2 SETTINGS query_mode = 'table';

SELECT 'eager bounded after pk queries loaded parts', count()
FROM system.parts
WHERE database = current_database() AND table = 't_index_eager_bounded_cache' AND active
    AND primary_key_bytes_in_memory > 0;

DROP STREAM t_index_eager_bounded_cache;

-- Stream tables can set the cache limit at creation time. ALTER is intentionally
-- unsupported because the setting is applied when the physical shard is created.
-- Parts of one ingest batch finalize before either is registered, so neither sees
-- the other as an eviction candidate: a fresh batch may transiently stay above
-- the limit until the next load-triggering event.
DROP STREAM IF EXISTS t_stream_index_cache_setting;
CREATE STREAM t_stream_index_cache_setting (p uint8, a uint64)
Engine=Stream(1, rand()) PARTITION BY p ORDER BY a
SETTINGS
    flush_threshold_ms = 1,
    index_granularity = 1,
    primary_key_lazy_load = 1,
    primary_key_cache_max_bytes = 1;

ALTER STREAM t_stream_index_cache_setting MODIFY SETTING primary_key_cache_max_bytes = 0; -- { serverError NOT_IMPLEMENTED }

INSERT INTO t_stream_index_cache_setting (p, a)
SELECT if(number < 4, 1, 2), number % 4 FROM numbers(8);
SELECT sleep(2) FORMAT Null;

SELECT 'stream create-time limit loaded parts', count()
FROM system.parts
WHERE database = current_database()
    AND table = 't_stream_index_cache_setting'
    AND active
    AND primary_key_bytes_in_memory > 0;

SELECT count() FROM t_stream_index_cache_setting
WHERE p = 1 AND a >= 2
SETTINGS query_mode = 'table';

SELECT 'stream after pk query loaded parts', count()
FROM system.parts
WHERE database = current_database()
    AND table = 't_stream_index_cache_setting'
    AND active
    AND primary_key_bytes_in_memory > 0;

DROP STREAM t_stream_index_cache_setting;
