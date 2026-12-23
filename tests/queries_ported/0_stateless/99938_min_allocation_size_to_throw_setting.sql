-- Ported from ClickHouse #105265 (04249_min_allocation_size_to_throw_on_memory_limit).
-- The upstream test drives the setting through clickhouse-local, which timeplusd local
-- does not support (it applies no memory-related server settings); the throw semantics
-- are covered by gtest_memory_tracker_min_alloc_to_throw.cpp instead. Here we only
-- assert the setting is registered and defaults to 0 (disabled = legacy behavior).
SELECT name, value
FROM system.server_settings
WHERE name = 'min_allocation_size_to_throw_on_memory_limit';
