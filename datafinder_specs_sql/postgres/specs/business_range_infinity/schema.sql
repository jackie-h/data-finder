DROP SCHEMA IF EXISTS "ranged" CASCADE

CREATE SCHEMA "ranged"

CREATE TABLE "ranged"."rates" ("code" VARCHAR, "amount" DOUBLE PRECISION, "from_z" DATE, "thru_z" DATE)
