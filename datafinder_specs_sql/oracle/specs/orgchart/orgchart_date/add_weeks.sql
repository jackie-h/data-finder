SELECT TRUNC(CAST("t0"."start_date" + INTERVAL '7' DAY(9) AS DATE)) AS "Add Weeks Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 2
