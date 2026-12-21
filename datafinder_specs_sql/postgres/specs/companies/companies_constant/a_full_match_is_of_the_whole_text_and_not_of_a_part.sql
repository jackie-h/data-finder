SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE NOT ('Customer X Complaints' ~ '^(X.*Compl)$') AND 'Customer X Complaints' ~ '^(.*X.*Compl.*)$' AND "t0"."id" = 1
