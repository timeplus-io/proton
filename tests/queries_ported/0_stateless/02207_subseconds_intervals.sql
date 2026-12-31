select 'test subtract[...]seconds()';
select '- test nanoseconds';
select subtract_nanoseconds(to_datetime64('2023-01-01 00:00:00.0000000', 7, 'UTC'), 1);
select subtract_nanoseconds(to_datetime64('2023-01-01 00:00:00.0000000', 7, 'UTC'), 100);
select subtract_nanoseconds(to_datetime64('2023-01-01 00:00:00.0000000', 7, 'UTC'), -1);
select subtract_nanoseconds(to_datetime64('2023-01-01 00:00:00.0000000', 7, 'UTC'), -100);

select '- test microseconds';
select subtract_microseconds(to_datetime64('2023-01-01 00:00:00.0000', 4, 'UTC'), 1);
select subtract_microseconds(to_datetime64('2023-01-01 00:00:00.0000', 4, 'UTC'), 100);
select subtract_microseconds(to_datetime64('2023-01-01 00:00:00.0000', 4, 'UTC'), -1);
select subtract_microseconds(to_datetime64('2023-01-01 00:00:00.0000', 4, 'UTC'), -100);

select '- test milliseconds';
select subtract_milliseconds(to_datetime64('2023-01-01 00:00:00.0', 1, 'UTC'), 1);
select subtract_milliseconds(to_datetime64('2023-01-01 00:00:00.0', 1, 'UTC'), 100);
select subtract_milliseconds(to_datetime64('2023-01-01 00:00:00.0', 1, 'UTC'), -1);
select subtract_milliseconds(to_datetime64('2023-01-01 00:00:00.0', 1, 'UTC'), -100);
