SELECT ABS(CAST('-1.5' AS DECIMAL(2, 1))) AS "abs", ROUND(CAST('1.2345' AS DECIMAL(5, 4)), 2) AS "round" FROM "main"."companies" AS "t0" WHERE "t0"."id" = 1
