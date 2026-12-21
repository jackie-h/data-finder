BEGIN EXECUTE IMMEDIATE 'CREATE USER "reporting" IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1920 THEN RAISE; END IF; END;
GRANT SELECT ANY TABLE TO "reporting"
CREATE OR REPLACE VIEW "reporting"."trades_with_account" AS SELECT "t0"."sym" AS "symbol", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" "t0" LEFT OUTER JOIN "ref_data"."account_master" "t1" ON ("t1"."ID" = "t0"."account_id" AND "t1"."in_z" <= "t0"."in_z" AND ("t1"."out_z" > "t0"."in_z" OR "t1"."out_z" IS NULL)) WHERE "t1"."ACCT_NAME" IS NOT NULL
