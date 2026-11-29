SELECT CASE WHEN "t0"."category" = 'Technology' OR "t0"."id" = 5 THEN 'yes' ELSE 'no' END AS "Expression" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
