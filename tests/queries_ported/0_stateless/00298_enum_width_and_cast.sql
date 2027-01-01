DROP STREAM IF EXISTS enum;

SET output_format_pretty_color = 1;
CREATE STREAM enum (x enum8('Hello' = -100, '\\' = 0, '\t\\t' = 111), y uint8) ENGINE = Memory;
INSERT INTO enum (y) VALUES (0);
SELECT * FROM enum ORDER BY x, y FORMAT PrettyCompactMonoBlock;
INSERT INTO enum (x) VALUES ('\\');
SELECT * FROM enum ORDER BY x, y FORMAT PrettyCompactMonoBlock;
INSERT INTO enum (x) VALUES ('\t\\t');
SELECT * FROM enum ORDER BY x, y FORMAT PrettyCompactMonoBlock;
SELECT x, y, to_int8(x), to_string(x) AS s, CAST(s AS enum8('Hello' = -100, '\\' = 0, '\t\\t' = 111)) AS casted FROM enum ORDER BY x, y FORMAT PrettyCompactMonoBlock;

DROP STREAM enum;
