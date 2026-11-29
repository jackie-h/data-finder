SELECT "t0"."name" AS "Name" FROM "main"."companies" "t0" WHERE CASE WHEN "t0"."category" = 'Technology' THEN 0 ELSE 1 END = 1 ORDER BY "t0"."id" ASC NULLS FIRST
