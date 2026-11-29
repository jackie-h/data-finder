SELECT "t0"."id" AS "Id", COUNT("t0"."name") OVER (PARTITION BY "t0"."category" ORDER BY "t0"."id" ASC NULLS FIRST) AS "named" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
