SELECT to_time(); -- { serverError NUMBER_OF_ARGUMENTS_DOESNT_MATCH }
SELECT to_time('2020-01-01 00:00:00', number) FROM numbers(1); -- { serverError ILLEGAL_COLUMN }
SELECT to_time('2020-01-01 00:00:00', number, 'UTC') FROM numbers(1); -- { serverError ILLEGAL_COLUMN }
SELECT 1;
