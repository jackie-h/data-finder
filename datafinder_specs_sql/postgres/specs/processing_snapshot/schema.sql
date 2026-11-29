DROP SCHEMA IF EXISTS "mkt" CASCADE

CREATE SCHEMA "mkt"

CREATE TABLE "mkt"."quotes" ("id" INT, "symbol" VARCHAR, "price" DOUBLE PRECISION, "taken_at" TIMESTAMP)

CREATE TABLE "mkt"."positions" ("id" INT, "symbol" VARCHAR)
