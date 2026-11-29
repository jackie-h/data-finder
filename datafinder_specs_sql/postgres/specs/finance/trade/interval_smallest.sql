SELECT MIN("t0"."out_z" - "t0"."in_z") AS "shortest" FROM "trading"."trades" AS "t0" WHERE "t0"."in_z" <= '2021-06-01 12:00:00' AND ("t0"."out_z" > '2021-06-01 12:00:00' OR "t0"."out_z" IS NULL)
