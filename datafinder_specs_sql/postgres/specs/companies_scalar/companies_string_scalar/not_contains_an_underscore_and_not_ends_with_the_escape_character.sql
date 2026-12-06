SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE NOT ("t0"."name" LIKE '%a!_b%' ESCAPE '!') AND NOT ("t0"."name" LIKE '%!!' ESCAPE '!') ORDER BY "t0"."id" ASC NULLS FIRST
