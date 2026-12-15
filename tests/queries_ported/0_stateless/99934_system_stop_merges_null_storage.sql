-- SYSTEM STOP MERGES must tolerate streams without a local historical storage.
-- Regression: StorageStream::getActionLock dereferenced the last shard's storage
-- unconditionally; it is null for in-memory streams (and for virtual replicas of
-- shards the node doesn't host), so a global STOP MERGES segfaulted the server.

DROP STREAM IF EXISTS 99934_mem_stream;
CREATE STREAM 99934_mem_stream(id int32) SETTINGS storage_type = 'memory';

SYSTEM STOP MERGES;
SYSTEM START MERGES;
SELECT 1;

DROP STREAM 99934_mem_stream;
