SELECT t0.id AS "Id", lag(t0.name, 0) OVER (ORDER BY t0.id ASC NULLS FIRST) AS "same" FROM main.companies AS t0 ORDER BY t0.id ASC NULLS FIRST
