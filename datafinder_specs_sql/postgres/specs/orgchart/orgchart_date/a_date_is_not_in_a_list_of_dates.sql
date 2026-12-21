SELECT "t0"."name" AS "Name" FROM "hr"."employees" AS "t0" WHERE NOT "t0"."start_date" IN ('2019-12-31', '2020-02-29') OR "t0"."start_date" IS NULL ORDER BY "t0"."id" ASC NULLS FIRST
