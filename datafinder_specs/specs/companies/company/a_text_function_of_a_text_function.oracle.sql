SELECT REPLACE(UPPER("t0"."name"), 'ACME', 'X') AS "Replace Upper Name" FROM "main"."companies" "t0" ORDER BY "t0"."name" ASC NULLS FIRST FETCH FIRST 1 ROWS ONLY
