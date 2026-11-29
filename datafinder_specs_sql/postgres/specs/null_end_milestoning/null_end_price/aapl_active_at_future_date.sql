SELECT "t0"."sym" AS "Symbol" FROM "mkt"."prices" AS "t0" WHERE "t0"."sym" = 'AAPL' AND "t0"."in_z" <= '2099-01-01 00:00:00' AND ("t0"."out_z" > '2099-01-01 00:00:00' OR "t0"."out_z" IS NULL)
