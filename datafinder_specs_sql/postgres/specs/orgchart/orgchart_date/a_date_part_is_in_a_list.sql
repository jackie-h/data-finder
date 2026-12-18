SELECT "t0"."id" AS "Id" FROM "hr"."employees" AS "t0" WHERE EXTRACT(YEAR FROM "t0"."start_date") IN (2019, 2021) ORDER BY "t0"."id" ASC NULLS FIRST
