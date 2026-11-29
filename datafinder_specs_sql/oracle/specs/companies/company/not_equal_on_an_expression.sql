SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE LOWER("t0"."name") <> 'acme corp' OR LOWER("t0"."name") IS NULL ORDER BY "t0"."id" ASC NULLS FIRST FETCH FIRST 2 ROWS ONLY
