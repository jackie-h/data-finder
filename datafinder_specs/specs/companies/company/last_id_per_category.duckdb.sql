SELECT t0.id AS "Id", t0.category AS "Category", LAST_VALUE(t0.id) OVER (PARTITION BY t0.category ORDER BY t0.id ASC NULLS FIRST) AS "Last Id" FROM main.companies AS t0 ORDER BY t0.id ASC NULLS FIRST
