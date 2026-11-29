SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE NOT SUBSTRING("t0"."name" FROM 1 FOR 4) IN ('beta', 'Hell') ORDER BY "t0"."id" ASC NULLS FIRST
