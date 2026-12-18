SELECT t0.id AS "id", t0.name AS "name" FROM (SELECT t1.id AS "id", t1.name AS "name" FROM main.companies AS t1 ORDER BY t1.id ASC NULLS FIRST OFFSET 1) AS t0 ORDER BY t0.name DESC
