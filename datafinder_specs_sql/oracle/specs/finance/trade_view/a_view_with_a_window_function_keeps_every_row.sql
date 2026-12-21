BEGIN EXECUTE IMMEDIATE 'CREATE USER "reporting" IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1920 THEN RAISE; END IF; END;
GRANT SELECT ANY TABLE TO "reporting"
CREATE OR REPLACE VIEW "reporting"."numbered" AS SELECT "t0"."sym" AS "symbol", ROW_NUMBER() OVER (ORDER BY "t0"."sym" ASC NULLS FIRST) AS "n", "t0"."in_z" AS "in_z", "t0"."out_z" AS "out_z" FROM "trading"."trades" "t0"
