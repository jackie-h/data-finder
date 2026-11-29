SELECT CASE WHEN "t0"."id" > 3 THEN "t0"."name" ELSE "t0"."category" END AS "Expression" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
