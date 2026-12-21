SELECT "t0"."id" AS "Id" FROM "main"."companies" AS "t0" WHERE NOT "t0"."category" IN ('Finance', 'Technology') OR "t0"."category" IS NULL ORDER BY "t0"."id" ASC NULLS FIRST
