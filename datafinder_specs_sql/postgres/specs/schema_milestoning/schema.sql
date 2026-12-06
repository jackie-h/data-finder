DROP SCHEMA IF EXISTS "mkt" CASCADE

CREATE SCHEMA "mkt"

DROP SCHEMA IF EXISTS "ref" CASCADE

CREATE SCHEMA "ref"

CREATE TABLE "mkt"."quotes" ("code" VARCHAR, "amount" DOUBLE PRECISION, "recorded_from" TIMESTAMP, "recorded_to" TIMESTAMP, "valid_from" DATE, "valid_to" DATE)

CREATE TABLE "ref"."rates" ("code" VARCHAR, "rate" DOUBLE PRECISION, "in_z" TIMESTAMP, "out_z" TIMESTAMP, "from_z" DATE, "thru_z" DATE)
