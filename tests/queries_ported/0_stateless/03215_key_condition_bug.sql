DROP STREAM IF EXISTS t;
CREATE STREAM t (x int8);
INSERT INTO t(x) VALUES (1);
SELECT sleep(3) FORMAT Null;
SELECT array_join([tuple_cast((to_nullable(10) * to_low_cardinality(20)) < materialize(30))]) AS row FROM table(t) WHERE row.1 = 0;

