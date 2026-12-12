SELECT "t0"."id" AS "Id", CASE WHEN "t0"."id" > 3 THEN 1 WHEN NOT "t0"."id" > 3 THEN 0 END AS "big" FROM "main"."companies" "t0" ORDER BY "t0"."id" ASC NULLS FIRST
