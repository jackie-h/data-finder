SELECT "t0"."id" AS "Id", NTILE(2) OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Quantile" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
