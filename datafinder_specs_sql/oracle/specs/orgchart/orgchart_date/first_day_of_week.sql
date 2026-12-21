SELECT TRUNC(CAST(TRUNC("t0"."start_date", 'IW') AS DATE)) AS "First Day Of Week Start Date" FROM "hr"."employees" "t0" WHERE "t0"."id" = 1
