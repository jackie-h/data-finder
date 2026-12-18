SELECT DISTINCT t0.category AS "category" FROM (SELECT t1.category AS "category" FROM main.companies AS t1 ORDER BY t1.category ASC NULLS FIRST OFFSET 1) AS t0 ORDER BY "category" ASC NULLS FIRST
