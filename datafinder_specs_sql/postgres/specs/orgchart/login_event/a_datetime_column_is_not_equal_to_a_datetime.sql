SELECT "t0"."id" AS "Id" FROM "hr"."login_events" AS "t0" WHERE "t0"."logged_out_at" <> '2025-01-01 00:00:01' OR "t0"."logged_out_at" IS NULL ORDER BY "t0"."id" ASC NULLS FIRST
