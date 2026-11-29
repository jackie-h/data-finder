SELECT CASE WHEN "t0"."id" IN (1, 3) THEN 1 WHEN NOT "t0"."id" IN (1, 3) THEN 0 END AS "Expression" FROM "main"."companies" "t0" ORDER BY "t0"."id" ASC NULLS FIRST FETCH FIRST 3 ROWS ONLY
