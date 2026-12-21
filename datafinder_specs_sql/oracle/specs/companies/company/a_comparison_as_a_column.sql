SELECT "t0"."name" AS "Name", CASE WHEN "t0"."category" = 'Technology' THEN 1 ELSE 0 END AS "Expression" FROM "main"."companies" "t0" ORDER BY "t0"."id" ASC NULLS FIRST FETCH FIRST 3 ROWS ONLY
