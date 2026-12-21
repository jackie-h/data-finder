SELECT "t0"."name" || ' (' || "t0"."category" || ')' AS "Expression" FROM "main"."companies" "t0" ORDER BY "t0"."name" ASC NULLS FIRST FETCH FIRST 2 ROWS ONLY
