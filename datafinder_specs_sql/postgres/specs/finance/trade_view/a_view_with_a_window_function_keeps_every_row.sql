CREATE SCHEMA IF NOT EXISTS "reporting"
DROP VIEW IF EXISTS "reporting"."numbered"
CREATE VIEW "reporting"."numbered" AS SELECT "t0"."sym" AS "symbol", ROW_NUMBER() OVER (ORDER BY "t0"."sym" ASC NULLS FIRST) AS "n", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" AS "t0"
