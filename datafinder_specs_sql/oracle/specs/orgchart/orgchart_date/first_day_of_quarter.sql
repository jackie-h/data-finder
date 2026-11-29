SELECT TRUNC(CAST(TRUNC("t0"."start_date", 'Q') AS DATE)) AS "First Day Of Quarter Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 3
