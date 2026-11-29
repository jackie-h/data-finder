SELECT "t0"."name" AS "Name" FROM "main"."companies" AS "t0" WHERE CASE WHEN "t0"."name" LIKE 'Acme%' THEN "t0"."id" > 1 ELSE "t0"."id" > 3 END ORDER BY "t0"."id" ASC NULLS FIRST
