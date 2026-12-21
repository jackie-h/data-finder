SELECT CAST(POWER(-3, 2) AS Nullable(Int64)) AS "squared", CAST(POWER(-3, 3) AS Nullable(Int64)) AS "cubed", CAST(POWER(-3, 0) AS Nullable(Int64)) AS "zeroth" FROM hr.employees AS t0 WHERE t0.id = 1
