SELECT t0.id AS "Id" FROM hr.employees AS t0 WHERE CAST(dateTrunc('MONTH', t0.start_date) AS Nullable(Date32)) = '2020-02-01'
