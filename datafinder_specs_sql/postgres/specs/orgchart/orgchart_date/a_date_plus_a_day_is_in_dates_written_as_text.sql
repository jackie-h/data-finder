SELECT "t0"."id" AS "Id" FROM "hr"."employees" AS "t0" WHERE CAST("t0"."start_date" + INTERVAL '1 DAY' AS DATE) IN ('2020-01-01', '2023-07-15') ORDER BY "t0"."id" ASC NULLS FIRST
