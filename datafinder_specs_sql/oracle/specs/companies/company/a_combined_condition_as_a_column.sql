SELECT "t0"."id" AS "Id", CASE WHEN "t0"."category" = 'Finance' OR "t0"."name" LIKE 'Acme%' THEN 1 ELSE 0 END AS "Expression" FROM "main"."companies" "t0" ORDER BY "t0"."id" ASC NULLS FIRST
