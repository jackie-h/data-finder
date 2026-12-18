SELECT "t0"."id" AS "id" FROM (SELECT "t1"."id" AS "id" FROM "main"."companies" "t1" ORDER BY "t1"."id" ASC NULLS FIRST FETCH FIRST 3 ROWS ONLY) "t0" OFFSET 1 ROWS
