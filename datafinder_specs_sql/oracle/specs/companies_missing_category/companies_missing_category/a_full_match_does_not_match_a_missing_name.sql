SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE REGEXP_LIKE("t0"."name", '^(.*)$') ORDER BY "t0"."id" ASC NULLS FIRST
