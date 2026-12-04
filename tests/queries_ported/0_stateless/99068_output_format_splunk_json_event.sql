select 'hello' as event, to_datetime64('2024-01-01 00:00:00', 3) as time, NULL as host format SplunkJSONEvent;
select 'hello' as event, NULL as time, 'h' as host, 1 as n format SplunkJSONEvent;
