DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("id" INT PRIMARY KEY, "name" VARCHAR NOT NULL, "manager_id" INT, "start_date" DATE)
