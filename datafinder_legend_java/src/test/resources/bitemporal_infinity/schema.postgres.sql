DROP SCHEMA IF EXISTS "mkt" CASCADE

CREATE SCHEMA "mkt"

CREATE TABLE "mkt"."quotes" ("code" VARCHAR, "amount" DOUBLE PRECISION, "in_z" TIMESTAMP, "out_z" TIMESTAMP, "from_z" DATE, "thru_z" DATE)
