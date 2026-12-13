SELECT "t0"."id" AS "Id", LEAD("t0"."name", 1, 'none') OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "next_name" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
