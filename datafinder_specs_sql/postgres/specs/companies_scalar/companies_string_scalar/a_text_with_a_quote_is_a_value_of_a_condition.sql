SELECT "t0"."id" AS "Id", CASE WHEN "t0"."category" = 'it''s' THEN 'it''s' ELSE 'don''t' END AS "which" FROM "main"."companies" AS "t0" WHERE "t0"."id" IN (4, 8) ORDER BY "t0"."id" ASC NULLS FIRST
