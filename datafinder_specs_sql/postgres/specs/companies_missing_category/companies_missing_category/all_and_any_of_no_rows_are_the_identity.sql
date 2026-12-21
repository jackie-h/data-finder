SELECT COALESCE(BOOL_AND("t0"."id" > 0), TRUE) AS "all_ids", COALESCE(BOOL_OR("t0"."id" > 0), FALSE) AS "any_ids" FROM "main"."companies" AS "t0" WHERE "t0"."id" = 99
