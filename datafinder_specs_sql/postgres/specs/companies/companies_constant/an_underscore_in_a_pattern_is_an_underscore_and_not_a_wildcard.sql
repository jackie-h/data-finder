SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE 'a_c' LIKE 'a!_%' ESCAPE '!' AND NOT ('abc' LIKE 'a!_%' ESCAPE '!') AND "t0"."id" = 1
