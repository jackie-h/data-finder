SELECT "t0"."name" AS "Name" FROM "main"."companies" AS "t0" WHERE NOT ("t0"."name" ~ '^(Acme .*)$') ORDER BY "t0"."name" ASC NULLS FIRST
