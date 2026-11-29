SELECT "t0"."id" AS "Id", RANK() OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Rank" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
