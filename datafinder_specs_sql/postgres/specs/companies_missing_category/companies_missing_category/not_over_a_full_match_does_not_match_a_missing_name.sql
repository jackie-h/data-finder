SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE NOT ("t0"."name" ~ '^(.*Corp)$') ORDER BY "t0"."id" ASC NULLS FIRST
