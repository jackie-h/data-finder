SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE '50% off' LIKE '%50!%%' ESCAPE '!' AND NOT ('50 percent' LIKE '%50!%%' ESCAPE '!') AND "t0"."id" = 1
