SELECT t0.id AS "Id", CASE WHEN t0.id < 3 THEN t0.category ELSE CASE WHEN t0.id < 5 THEN 'mid' ELSE 'high' END END AS "size" FROM main.companies AS t0 ORDER BY t0.id ASC NULLS FIRST
