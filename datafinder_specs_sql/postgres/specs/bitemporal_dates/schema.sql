DROP SCHEMA IF EXISTS "dated" CASCADE

CREATE SCHEMA "dated"

CREATE TABLE "dated"."quotes" ("code" VARCHAR, "amount" DOUBLE PRECISION, "in_z" TIMESTAMP, "out_z" TIMESTAMP, "from_z" DATE, "thru_z" DATE)
