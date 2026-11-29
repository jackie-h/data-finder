SELECT SUBSTR(LOWER("t0"."name"), 1, 4) AS "Left Lower Name" FROM "main"."companies" "t0" ORDER BY "t0"."name" ASC NULLS FIRST FETCH FIRST 1 ROWS ONLY
