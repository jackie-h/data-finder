SELECT TRUNC(CAST("t0"."start_date" - INTERVAL '14' DAY(9) AS DATE)) AS "Subtract Weeks Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 1
