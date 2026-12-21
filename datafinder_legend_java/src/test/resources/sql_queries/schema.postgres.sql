DROP SCHEMA IF EXISTS "org" CASCADE

CREATE SCHEMA "org"

CREATE TABLE "org"."people" ("person_id" INT, "first_name" VARCHAR, "age" INT, "firm_id" INT, "firm_name" VARCHAR)

CREATE TABLE "org"."firms" ("id" INT, "name" VARCHAR)

CREATE TABLE "org"."trades" ("acc_num" INT, "gsn" VARCHAR, "qty" INT)

CREATE TABLE "org"."rates" ("code" VARCHAR, "amount" DOUBLE PRECISION, "from_z" DATE, "thru_z" DATE)

CREATE TABLE "org"."quotes" ("code" VARCHAR, "amount" DOUBLE PRECISION, "in_z" TIMESTAMP, "out_z" TIMESTAMP, "from_z" DATE, "thru_z" DATE)

CREATE TABLE "org"."holders" ("id" INT, "rate_code" VARCHAR)

CREATE TABLE "org"."units" ("unit_id" INT, "name" VARCHAR, "parent_id" INT, "active" INT)
