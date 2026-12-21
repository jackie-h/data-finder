SELECT "t0"."id" AS "Id", NTILE(4) OVER (PARTITION BY "t0"."category" ORDER BY "t0"."id" ASC NULLS FIRST) AS "quarter" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
