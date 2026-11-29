SELECT CAST(DATE_TRUNC('QUARTER', "t0"."start_date") AS DATE) AS "First Day Of Quarter Start Date" FROM "hr"."employees" AS "t0" WHERE "t0"."id" = 3
