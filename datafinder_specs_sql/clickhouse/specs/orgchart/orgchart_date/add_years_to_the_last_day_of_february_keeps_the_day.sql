SELECT CAST(CAST('2019-02-28' AS Nullable(Date32)) + INTERVAL '1' YEAR AS Nullable(Date32)) AS "Add Years 2019-02-28" FROM hr.employees AS t0 WHERE t0.id = 1
