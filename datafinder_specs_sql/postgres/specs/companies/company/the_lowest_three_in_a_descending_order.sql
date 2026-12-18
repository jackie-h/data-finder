SELECT "t0"."id" AS "id" FROM (SELECT "t1"."id" AS "id" FROM "main"."companies" AS "t1" ORDER BY "t1"."id" ASC NULLS FIRST LIMIT 3) AS "t0" ORDER BY "t0"."id" DESC NULLS LAST
