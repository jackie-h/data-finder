DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("id" INT, "name" VARCHAR, "street" VARCHAR, "home_country" INT, "citizen_ref" INT)

CREATE TABLE "hr"."country_refs" ("ref" INT, "code" VARCHAR, "valid_from" DATE, "valid_to" DATE)

CREATE TABLE "hr"."countries" ("code" VARCHAR, "name" VARCHAR)
