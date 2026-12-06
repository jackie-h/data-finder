SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE REGEXP_LIKE(UPPER("t0"."name"), 'AC.*E') ORDER BY "t0"."id" ASC NULLS FIRST
