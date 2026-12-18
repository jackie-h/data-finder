SELECT "t0"."id" AS "Id" FROM "hr"."employees" "t0" WHERE TRUNC(CAST("t0"."start_date" + INTERVAL '1' DAY(9) AS DATE)) = '2020-03-01'
