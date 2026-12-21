SELECT STRING_AGG("t0"."name", ''', ''' ORDER BY "t0"."id" ASC NULLS FIRST) AS "names" FROM "main"."companies" AS "t0" WHERE "t0"."id" IN (4, 8)
