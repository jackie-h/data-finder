SELECT "t0"."id" AS "Id", "t0"."name" AS "Name" FROM "main"."companies" AS "t0" WHERE "t0"."name" LIKE 'a!_%' ESCAPE '!' OR "t0"."name" LIKE '%!_b' ESCAPE '!' ORDER BY "t0"."id" ASC NULLS FIRST
