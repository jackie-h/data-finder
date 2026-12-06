SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE NOT ("t0"."name" LIKE '%50!%%' ESCAPE '!') ORDER BY "t0"."id" ASC NULLS FIRST
