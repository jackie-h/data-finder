SELECT DISTINCT "t0"."category" AS "Category", "t0"."name" AS "Name" FROM "main"."companies" "t0" ORDER BY "t0"."category" ASC NULLS FIRST, "t0"."name" ASC NULLS FIRST FETCH FIRST 3 ROWS ONLY
