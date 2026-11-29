SELECT "t0"."id" AS "Id", NTILE(2) OVER (PARTITION BY "t0"."category" ORDER BY "t0"."id" ASC NULLS FIRST) AS "half" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
