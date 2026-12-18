SELECT "t0"."id" AS "Id" FROM "hr"."employees" AS "t0" WHERE CAST("t0"."start_date" + INTERVAL '1 DAY' AS DATE) = '2020-03-01'
