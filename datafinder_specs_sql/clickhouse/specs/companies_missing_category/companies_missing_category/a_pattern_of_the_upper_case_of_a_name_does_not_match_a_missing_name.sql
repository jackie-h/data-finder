SELECT t0.id AS "Id" FROM main.companies AS t0 WHERE match(UPPER(t0.name), 'AC.*E') ORDER BY t0.id ASC NULLS FIRST
