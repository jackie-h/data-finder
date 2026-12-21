CREATE SCHEMA IF NOT EXISTS "reporting"
DROP VIEW IF EXISTS "reporting"."goog_account"
CREATE VIEW "reporting"."goog_account" AS SELECT "t1"."ACCT_NAME" AS "account_name", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" AS "t0" LEFT OUTER JOIN "ref_data"."account_master" AS "t1" ON ("t1"."ID" = "t0"."account_id" AND "t1"."in_z" <= "t0"."in_z" AND ("t1"."out_z" > "t0"."in_z" OR "t1"."out_z" IS NULL)) WHERE "t0"."sym" = 'GOOG'
