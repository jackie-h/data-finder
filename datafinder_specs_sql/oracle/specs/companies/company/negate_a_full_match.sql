SELECT "t0"."name" AS "Name" FROM "main"."companies" "t0" WHERE NOT (REGEXP_LIKE("t0"."name", '^(Acme .*)$')) ORDER BY "t0"."name" ASC NULLS FIRST
