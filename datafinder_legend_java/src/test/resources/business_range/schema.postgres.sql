DROP SCHEMA IF EXISTS "mkt" CASCADE

CREATE SCHEMA "mkt"

CREATE TABLE "mkt"."rates" ("code" VARCHAR, "amount" DOUBLE PRECISION, "from_z" DATE, "thru_z" DATE)
