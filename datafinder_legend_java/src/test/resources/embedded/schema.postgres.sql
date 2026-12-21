DROP SCHEMA IF EXISTS "ref_data" CASCADE

CREATE SCHEMA "ref_data"

DROP SCHEMA IF EXISTS "trading" CASCADE

CREATE SCHEMA "trading"

CREATE TABLE "ref_data"."branch_master" ("ID" INT, "CITY" VARCHAR)

CREATE TABLE "ref_data"."account_master" ("ID" INT, "ACCT_NAME" VARCHAR, "BRANCH_ID" INT)

CREATE TABLE "trading"."trades" ("sym" VARCHAR, "price" DOUBLE PRECISION, "is_settled" BOOLEAN, "account_id" INT, "in_z" TIMESTAMP, "out_z" TIMESTAMP, "acct_name" VARCHAR, "branch_city" VARCHAR)
