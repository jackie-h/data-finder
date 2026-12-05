SELECT t0.id AS "Id", CAST(t0.id AS Nullable(Float64)) / 2 AS "half", CAST(7 AS Nullable(Float64)) / t0.id AS "seven_over" FROM hr.employees AS t0 ORDER BY t0.id ASC NULLS FIRST
