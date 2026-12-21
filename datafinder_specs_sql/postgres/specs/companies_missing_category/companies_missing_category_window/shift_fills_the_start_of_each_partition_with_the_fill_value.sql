SELECT "t0"."id" AS "Id", LAG("t0"."id", 1, 0) OVER (PARTITION BY "t0"."category" ORDER BY "t0"."id" ASC NULLS FIRST) AS "before" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
