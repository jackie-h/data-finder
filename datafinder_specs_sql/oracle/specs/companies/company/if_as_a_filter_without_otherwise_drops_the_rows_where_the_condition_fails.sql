SELECT "t0"."name" AS "Name" FROM "main"."companies" "t0" WHERE CASE WHEN "t0"."category" = 'Finance' THEN 1 END = 1 ORDER BY "t0"."id" ASC NULLS FIRST
