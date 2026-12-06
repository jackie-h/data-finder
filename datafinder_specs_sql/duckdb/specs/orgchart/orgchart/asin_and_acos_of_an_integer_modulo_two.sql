SELECT t0.id AS "Id", (t0.id % 2 + 2) % 2 AS "odd", ASIN((t0.id % 2 + 2) % 2) AS "asin", ACOS((t0.id % 2 + 2) % 2) AS "acos" FROM hr.employees AS t0 ORDER BY t0.id ASC NULLS FIRST
