SELECT "t0"."id" AS "Id", REPEAT("t0"."category", 1) AS "Repeat Category" FROM "main"."companies" AS "t0" WHERE "t0"."id" IN (3, 5, 6) ORDER BY "t0"."id" ASC NULLS FIRST
