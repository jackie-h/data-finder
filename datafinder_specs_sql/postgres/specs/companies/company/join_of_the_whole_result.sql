SELECT STRING_AGG("t0"."category", '/' ORDER BY "t0"."id" ASC NULLS FIRST) AS "Join Category" FROM "main"."companies" AS "t0"
