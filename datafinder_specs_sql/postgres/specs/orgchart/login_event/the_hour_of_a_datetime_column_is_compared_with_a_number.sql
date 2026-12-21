SELECT "t0"."id" AS "Id" FROM "hr"."login_events" AS "t0" WHERE EXTRACT(HOUR FROM "t0"."logged_in_at") >= 10 ORDER BY "t0"."id" ASC NULLS FIRST
