SELECT "t0"."id" AS "Id" FROM "hr"."employees" "t0" WHERE TRUNC(CAST(TRUNC("t0"."start_date", 'MM') AS DATE)) = '2020-02-01'
