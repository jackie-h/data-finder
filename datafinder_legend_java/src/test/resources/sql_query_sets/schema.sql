DROP SCHEMA IF EXISTS "org" CASCADE

CREATE SCHEMA "org"

CREATE TABLE "org"."retail_customers" ("id" INT, "name" VARCHAR)

CREATE TABLE "org"."corporate_customers" ("id" INT, "name" VARCHAR)

CREATE TABLE "org"."orders" ("id" INT, "customer_id" INT, "amount" INT)

CREATE TABLE "org"."applications_a" ("id" INT, "first_name" VARCHAR, "nick_name" VARCHAR, "home" VARCHAR, "firm_name" VARCHAR)

CREATE TABLE "org"."applications_b" ("id" INT, "given_name" VARCHAR, "known_as" VARCHAR, "address" VARCHAR)
