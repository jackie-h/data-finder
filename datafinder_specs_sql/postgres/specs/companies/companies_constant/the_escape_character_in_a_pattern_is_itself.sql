SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE 'wow!' LIKE '%w!!' ESCAPE '!' AND NOT ('wow' LIKE '%w!!' ESCAPE '!') AND "t0"."id" = 1
