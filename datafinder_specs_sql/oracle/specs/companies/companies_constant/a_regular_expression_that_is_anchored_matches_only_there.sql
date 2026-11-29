SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE NOT (REGEXP_LIKE('abc', '^b')) AND REGEXP_LIKE('abc', 'b') AND "t0"."id" = 1
