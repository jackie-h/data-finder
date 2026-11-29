SELECT CASE WHEN "t0"."name" LIKE 'Acme%' THEN 1 ELSE 0 END AS "Expression" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
