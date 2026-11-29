SELECT UPPER("t0"."name") || '/' || LOWER("t0"."category") AS "Expression" FROM "main"."companies" "t0" ORDER BY "t0"."name" ASC NULLS FIRST FETCH FIRST 1 ROWS ONLY
