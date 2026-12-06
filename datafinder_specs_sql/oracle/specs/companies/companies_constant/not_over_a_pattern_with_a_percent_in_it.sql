SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE NOT (CASE WHEN '100% sure' LIKE '1!%%' THEN 1 WHEN NOT '100% sure' LIKE '1!%%' THEN 0 END ESCAPE '!') = 1 AND "t0"."id" = 1
