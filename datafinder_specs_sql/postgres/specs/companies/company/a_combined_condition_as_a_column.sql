SELECT "t0"."id" AS "Id", "t0"."category" = 'Finance' OR "t0"."name" LIKE 'Acme%' AS "Expression" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
