SELECT EXTRACT(YEAR FROM "t0"."in_z") AS "Year Valid From" FROM "trading"."trades" "t0" WHERE "t0"."in_z" <= '2023-12-01 12:00:00' AND ("t0"."out_z" > '2023-12-01 12:00:00' OR "t0"."out_z" IS NULL)
