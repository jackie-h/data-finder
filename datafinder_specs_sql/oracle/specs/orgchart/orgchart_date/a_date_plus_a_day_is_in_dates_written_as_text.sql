SELECT "t0"."id" AS "Id" FROM "hr"."employees" "t0" WHERE TRUNC(CAST("t0"."start_date" + INTERVAL '1' DAY(9) AS DATE)) IN ('2020-01-01', '2023-07-15') ORDER BY "t0"."id" ASC NULLS FIRST
