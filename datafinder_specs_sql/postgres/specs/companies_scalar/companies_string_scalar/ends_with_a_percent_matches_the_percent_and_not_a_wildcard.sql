SELECT "t0"."id" AS "Id", "t0"."name" AS "Name" FROM "main"."companies" AS "t0" WHERE "t0"."category" = 'Percent' AND "t0"."name" LIKE '%0!%' ESCAPE '!' ORDER BY "t0"."id" ASC NULLS FIRST
