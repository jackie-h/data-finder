SELECT CAST(dateTrunc('QUARTER', t0.start_date) AS Nullable(Date32)) AS "First Day Of Quarter Start Date" FROM hr.employees AS t0 WHERE t0.id = 3
