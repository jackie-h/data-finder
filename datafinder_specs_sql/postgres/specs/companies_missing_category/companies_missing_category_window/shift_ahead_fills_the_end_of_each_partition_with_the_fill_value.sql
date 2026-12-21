SELECT "t0"."id" AS "Id", LEAD("t0"."id", 1, -1) OVER (PARTITION BY "t0"."category" ORDER BY "t0"."id" ASC NULLS FIRST) AS "after" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
