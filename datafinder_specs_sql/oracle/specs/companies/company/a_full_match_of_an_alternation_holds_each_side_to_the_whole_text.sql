SELECT "t0"."name" AS "Name" FROM "main"."companies" "t0" WHERE REGEXP_LIKE("t0"."name", '^(Acme|Acme Corp)$') ORDER BY "t0"."name" ASC NULLS FIRST
