SELECT BOOL_AND("t0"."id" > 0) AS "all_ids", BOOL_OR("t0"."id" > 0) AS "any_ids" FROM "main"."companies" AS "t0" WHERE "t0"."id" = 99
