SELECT TRUNC(CAST("t0"."start_date" - INTERVAL '5' DAY(9) AS DATE)) AS "Subtract Days Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 3
