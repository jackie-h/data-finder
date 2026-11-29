SELECT CAST(DATE_TRUNC('WEEK', "t0"."start_date") AS DATE) AS "First Day Of Week Start Date" FROM "hr"."employees" AS "t0" WHERE "t0"."id" = 1
