SELECT "t0"."id" AS "Id", PERCENT_RANK() OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Percent Rank" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
