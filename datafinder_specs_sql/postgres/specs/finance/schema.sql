DROP SCHEMA IF EXISTS "ref_data" CASCADE

CREATE SCHEMA "ref_data"

DROP SCHEMA IF EXISTS "trading" CASCADE

CREATE SCHEMA "trading"

CREATE TABLE "ref_data"."account_master" ("ID" INT, "ACCT_NAME" VARCHAR, "BRANCH_ID" INT, "DESK_ID" INT, "in_z" TIMESTAMP, "out_z" TIMESTAMP)

CREATE TABLE "ref_data"."branch" ("ID" INT, "CITY" VARCHAR)

CREATE TABLE "ref_data"."desk" ("ID" INT, "NAME" VARCHAR)

CREATE TABLE "ref_data"."price" ("SYM" VARCHAR, "PRICE" DOUBLE PRECISION, "in_z" TIMESTAMP, "out_z" TIMESTAMP)

CREATE TABLE "trading"."trades" ("sym" VARCHAR, "price" DOUBLE PRECISION, "is_settled" BOOLEAN, "account_id" INT, "in_z" TIMESTAMP, "out_z" TIMESTAMP)

CREATE TABLE "trading"."contractualposition" ("DATE" DATE, "QUANTITY" DOUBLE PRECISION, "NPV" DOUBLE PRECISION, "ACCOUNT_ID" INT, "in_z" TIMESTAMP, "out_z" TIMESTAMP)

CREATE TABLE "trading"."financialmeasure" ("DATE" DATE, "ACCOUNT_ID" INT, "MEASURE_TYPE" VARCHAR, "MEASURE_VALUE" DECIMAL(18,2), "in_z" TIMESTAMP, "out_z" TIMESTAMP)
