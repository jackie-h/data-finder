SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE NOT (REGEXP_LIKE("t0"."name", '^(.*Corp)$')) ORDER BY "t0"."id" ASC NULLS FIRST
