SELECT "t0"."id" AS "Id" FROM "hr"."employees" AS "t0" WHERE CAST(DATE_TRUNC('MONTH', "t0"."start_date") AS DATE) = '2020-02-01'
