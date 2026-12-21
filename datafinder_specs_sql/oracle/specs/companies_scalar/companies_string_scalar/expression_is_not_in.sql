SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE NOT SUBSTR("t0"."name", 1, 4) IN ('beta', 'Hell') OR SUBSTR("t0"."name", 1, 4) IS NULL ORDER BY "t0"."id" ASC NULLS FIRST
