SELECT "t0"."id" AS "Id", "t0"."category" AS "category" FROM "main"."companies" AS "t0" WHERE "t0"."category" <> 'Finance' OR "t0"."category" IS NULL ORDER BY "t0"."id" ASC NULLS FIRST
