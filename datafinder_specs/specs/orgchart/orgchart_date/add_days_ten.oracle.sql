SELECT TRUNC(CAST("t0"."start_date" + INTERVAL '10' DAY(9) AS DATE)) AS "Add Days Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 1
