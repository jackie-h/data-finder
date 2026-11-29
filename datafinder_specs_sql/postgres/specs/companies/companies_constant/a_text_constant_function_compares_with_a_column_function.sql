SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE (UPPER('Acme Corp') = UPPER("t0"."name") OR (UPPER('Acme Corp') IS NULL AND UPPER("t0"."name") IS NULL)) AND "t0"."id" = 1
