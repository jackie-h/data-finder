DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("id" INT, "name" VARCHAR, "manager_id" INT, "start_date" DATE)

CREATE TABLE "hr"."login_events" ("id" INT, "employee_id" INT, "logged_in_at" TIMESTAMP)
