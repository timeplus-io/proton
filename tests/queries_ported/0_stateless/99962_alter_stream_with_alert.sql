-- Tags: no-parallel, use_python_udf
-- Regression test for #12576.

DROP ALERT IF EXISTS alert_12576;
DROP FUNCTION IF EXISTS udf_12576;
DROP STREAM IF EXISTS alter_alert_12576;

CREATE STREAM alter_alert_12576
(
    symbol string,
    last_price float64,
    change_pct float32,
    ts datetime
);

CREATE OR REPLACE FUNCTION udf_12576 (v string) RETURNS string LANGUAGE PYTHON AS $$
def udf_12576(values):
    return values
$$;

-- The alert registers itself in DatabaseCatalog::view_dependencies of the stream
CREATE ALERT alert_12576
BATCH 1 EVENTS WITH TIMEOUT 1s
LIMIT 1 ALERTS PER 1s
CALL udf_12576
AS SELECT symbol AS v FROM alter_alert_12576 WHERE change_pct <= -1;

SELECT sleep(1) FORMAT Null;

-- Sanity check: without the dependency edge the ALTER below would pass even on a broken build
SELECT has(dependencies_table, 'alert_12576')
FROM system.tables
WHERE database = current_database() AND name = 'alter_alert_12576';

-- Before the fix every one of these failed with Code: 49 (the crash was not ADD COLUMN specific)
ALTER STREAM alter_alert_12576 ADD COLUMN open_price float64;
ALTER STREAM alter_alert_12576 ADD COLUMN high float64;
ALTER STREAM alter_alert_12576 MODIFY COMMENT 'touched after alert creation';

SELECT name FROM system.columns
WHERE database = current_database() AND table = 'alter_alert_12576' AND name IN ('open_price', 'high')
ORDER BY name;

-- The alert must survive the schema change of its source stream
SELECT count() FROM system.tables
WHERE database = current_database() AND name = 'alert_12576' AND engine = 'StorageAlert';

DROP ALERT alert_12576;
DROP FUNCTION IF EXISTS udf_12576;
DROP STREAM IF EXISTS alter_alert_12576;
