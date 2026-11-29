SELECT "t0"."id" AS "Id", LAG("t0"."id", 1) OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Lag Id" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
