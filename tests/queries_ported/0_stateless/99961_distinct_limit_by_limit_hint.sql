SELECT count() FROM (SELECT DISTINCT int_div(number, 5) AS a, number AS b FROM numbers(100) LIMIT 1 BY a LIMIT 10) SETTINGS max_threads = 1, max_block_size = 1, allow_experimental_analyzer = 0;
SELECT count() FROM (SELECT DISTINCT int_div(number, 5) AS a, number AS b FROM numbers(100) LIMIT 1 BY a LIMIT 10) SETTINGS max_threads = 1, max_block_size = 1, allow_experimental_analyzer = 1;
