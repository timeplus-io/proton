DROP STREAM IF EXISTS test_99950;

-- A long flush window keeps every record below in one historical commit batch
CREATE STREAM test_99950(i int) SETTINGS flush_threshold_ms=6000;

INSERT INTO test_99950(i) SETTINGS idempotent_id='test_99950_k1' VALUES (1);
ALTER STREAM test_99950 ADD COLUMN j int DEFAULT 7;
INSERT INTO test_99950(i, j) SETTINGS idempotent_id='test_99950_k2' VALUES (2, 2);
INSERT INTO test_99950(i, j) SETTINGS idempotent_id='test_99950_k3' VALUES (3, 3);
INSERT INTO test_99950(i, j) SETTINGS idempotent_id='test_99950_k4' VALUES (4, 4);

SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;
SELECT sleep(3) FORMAT Null;

SELECT i, j FROM table(test_99950) ORDER BY i;

DROP STREAM test_99950;
