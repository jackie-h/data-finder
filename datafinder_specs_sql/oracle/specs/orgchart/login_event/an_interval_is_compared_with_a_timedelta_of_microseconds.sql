SELECT "t0"."id" AS "Id" FROM "hr"."login_events" "t0" WHERE "t0"."logged_out_at" - "t0"."logged_in_at" > INTERVAL '0.5' SECOND(9) ORDER BY "t0"."id" ASC NULLS FIRST
