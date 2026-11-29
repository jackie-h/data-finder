SELECT REPLACE(UPPER("t0"."name"), 'ACME', 'X') AS "Replace Upper Name" FROM "main"."companies" AS "t0" ORDER BY "t0"."name" ASC NULLS FIRST LIMIT 1
