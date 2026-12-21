CREATE SCHEMA IF NOT EXISTS "reporting"
DROP VIEW IF EXISTS "reporting"."trade_branch"
CREATE VIEW "reporting"."trade_branch" AS SELECT "t0"."sym" AS "symbol", "t1"."CITY" AS "account_branch_city", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" AS "t0" LEFT OUTER JOIN "ref_data"."account_master" AS "t2" ON ("t2"."ID" = "t0"."account_id" AND "t2"."in_z" <= "t0"."in_z" AND ("t2"."out_z" > "t0"."in_z" OR "t2"."out_z" IS NULL)) LEFT OUTER JOIN "ref_data"."branch" AS "t1" ON ("t1"."ID" = "t2"."BRANCH_ID")
