SELECT "t0"."id" AS "Id" FROM "main"."companies" "t0" WHERE NOT (REGEXP_LIKE('Customer X Complaints', '^(X.*Compl)$')) AND REGEXP_LIKE('Customer X Complaints', '^(.*X.*Compl.*)$') AND "t0"."id" = 1
