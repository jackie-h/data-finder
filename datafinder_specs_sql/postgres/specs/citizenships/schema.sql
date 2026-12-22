DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("id" INT, "name" VARCHAR)

CREATE TABLE "hr"."citizenships" ("id" INT, "employee_id" INT, "country_code" VARCHAR, "valid_from" DATE, "valid_to" DATE)

CREATE TABLE "hr"."countries" ("code" VARCHAR, "name" VARCHAR)
