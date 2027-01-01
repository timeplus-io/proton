SELECT *
FROM
(
    SELECT tuple_cast(1) AS a
    UNION ALL
    SELECT tuple_cast(1) AS a
)
ORDER BY a;
