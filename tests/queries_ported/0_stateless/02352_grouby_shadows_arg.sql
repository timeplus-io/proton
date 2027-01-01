-- { echoOn }
SELECT to_string(dummy) as dummy FROM system.one GROUP BY dummy;
SELECT to_string(dummy+1) as dummy FROM system.one GROUP BY dummy;
SELECT to_string((to_int8(dummy)+2) * (to_int8(dummy)+2)) as dummy FROM system.one GROUP BY dummy;
SELECT round(number % 3) AS number FROM numbers(20) GROUP BY number ORDER BY number ASC;
