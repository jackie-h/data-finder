SELECT COALESCE(MIN(1), 1) AS "true_all", COALESCE(MAX(1), 0) AS "true_any", COALESCE(MIN(0), 1) AS "false_all", COALESCE(MAX(0), 0) AS "false_any" FROM "main"."companies" "t0" WHERE "t0"."id" = 1
