SELECT CAST(CAST('2021-04-30' AS Nullable(Date32)) + INTERVAL '1' MONTH AS Nullable(Date32)) AS "Add Months 2021-04-30" FROM hr.employees AS t0 WHERE t0.id = 1
