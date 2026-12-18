SELECT "t0"."id" AS "Id" FROM "hr"."login_events" AS "t0" WHERE NOT "t0"."logged_in_at" IN ('2024-12-31 23:59:59', '2025-01-01 00:00:00') ORDER BY "t0"."id" ASC NULLS FIRST
