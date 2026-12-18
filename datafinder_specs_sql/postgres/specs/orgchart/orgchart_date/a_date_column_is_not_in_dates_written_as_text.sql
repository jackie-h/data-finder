SELECT "t0"."id" AS "Id" FROM "hr"."employees" AS "t0" WHERE NOT "t0"."start_date" IN ('2019-12-31', '2023-07-14') OR "t0"."start_date" IS NULL ORDER BY "t0"."id" ASC NULLS FIRST
