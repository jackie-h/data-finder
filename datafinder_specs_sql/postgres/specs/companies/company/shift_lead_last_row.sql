SELECT "t0"."id" AS "Id", LEAD("t0"."id", 1) OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Lead Id" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
