SELECT CAST(CAST('2020-03-31' AS Nullable(Date32)) - INTERVAL '1' MONTH AS Nullable(Date32)) AS "Subtract Months 2020-03-31" FROM hr.employees AS t0 WHERE t0.id = 1
