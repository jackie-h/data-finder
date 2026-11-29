SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE 'Hello' LIKE '%ell%' AND REGEXP_LIKE('Hello', '^H.*o$') AND "t0"."id" = 1
