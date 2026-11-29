SELECT "t0"."id" AS "Id", ROW_NUMBER() OVER (ORDER BY "t0"."id" ASC NULLS FIRST) AS "Row Number" FROM "main"."companies" AS "t0" ORDER BY "t0"."id" ASC NULLS FIRST
