SELECT "t0"."id" AS "Id" FROM "hr"."employees" AS "t0" WHERE CAST(DATE_TRUNC('MONTH', "t0"."start_date") AS DATE) = '2021-03-01'
