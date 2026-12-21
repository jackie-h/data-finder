SELECT "t0"."id" AS "Id", LTRIM("t0"."name") AS "lstrip", RTRIM("t0"."name") AS "rstrip" FROM "main"."companies" AS "t0" WHERE "t0"."id" IN (2, 5, 7) ORDER BY "t0"."id" ASC NULLS FIRST
