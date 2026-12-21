SELECT "t0"."id" AS "Id" FROM "hr"."employees" "t0" WHERE TRUNC(CAST("t0"."start_date" - INTERVAL '1' DAY(9) AS DATE)) > '2021-02-28' ORDER BY "t0"."id" ASC NULLS FIRST
