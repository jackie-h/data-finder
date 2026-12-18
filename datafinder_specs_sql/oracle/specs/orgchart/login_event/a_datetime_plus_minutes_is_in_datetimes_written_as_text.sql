SELECT "t0"."id" AS "Id" FROM "hr"."login_events" "t0" WHERE "t0"."logged_in_at" + INTERVAL '30' MINUTE(9) IN ('2024-02-29 10:30:00', '2024-06-10 11:00:15') ORDER BY "t0"."id" ASC NULLS FIRST
