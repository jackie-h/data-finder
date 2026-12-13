SELECT "t0"."id" AS "Id", "t0"."name" || 'it''s' AS "with_a_quote" FROM "main"."companies" AS "t0" WHERE "t0"."id" > 1 ORDER BY "t0"."id" ASC NULLS FIRST
