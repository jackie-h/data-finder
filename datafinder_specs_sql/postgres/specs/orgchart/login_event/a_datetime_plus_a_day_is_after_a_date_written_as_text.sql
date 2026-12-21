SELECT "t0"."id" AS "Id" FROM "hr"."login_events" AS "t0" WHERE "t0"."logged_in_at" + INTERVAL '1 DAY' > '2025-01-01 00:00:00' ORDER BY "t0"."id" ASC NULLS FIRST
