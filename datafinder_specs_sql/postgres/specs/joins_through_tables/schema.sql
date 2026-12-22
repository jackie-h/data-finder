DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("id" INT, "name" VARCHAR, "street" VARCHAR, "postcode" VARCHAR, "department_code" VARCHAR)

CREATE TABLE "hr"."postcode_areas" ("postcode" VARCHAR, "country_code" VARCHAR)

CREATE TABLE "hr"."countries" ("code" VARCHAR, "name" VARCHAR)

CREATE TABLE "hr"."projects" ("id" INT, "name" VARCHAR)

CREATE TABLE "hr"."assignments" ("employee_id" INT, "project_id" INT)

CREATE TABLE "hr"."departments" ("code" VARCHAR, "cost_centre_code" VARCHAR)

CREATE TABLE "hr"."cost_centres" ("code" VARCHAR, "site_code" VARCHAR)

CREATE TABLE "hr"."sites" ("code" VARCHAR, "name" VARCHAR)

CREATE TABLE "hr"."citizenships" ("id" INT, "employee_id" INT, "country_code" VARCHAR, "valid_from" DATE, "valid_to" DATE)
