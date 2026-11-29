SELECT "t0"."id" AS "Id", MAX("t0"."id") OVER (PARTITION BY "t0"."category") AS "Max Id" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
