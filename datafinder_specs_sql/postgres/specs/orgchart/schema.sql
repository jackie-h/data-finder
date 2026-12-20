DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("id" INT, "name" VARCHAR, "manager_id" INT, "start_date" DATE)

CREATE TABLE "hr"."login_events" ("id" INT, "employee_id" INT, "logged_in_at" TIMESTAMP, "logged_out_at" TIMESTAMP)

CREATE TABLE "hr"."levels" ("id" INT, "employee_id" INT, "level" INT, "band" INT, "in_z" TIMESTAMP, "out_z" TIMESTAMP)

CREATE TABLE "hr"."salaries" ("id" INT, "employee_id" INT, "salary" DECIMAL(10,2), "budget" DECIMAL(10,2), "in_z" TIMESTAMP, "out_z" TIMESTAMP)

CREATE TABLE "hr"."reviews" ("id" INT, "employee_id" INT, "due_date" DATE, "reviewed_on" DATE, "rating" DOUBLE PRECISION, "target_rating" DOUBLE PRECISION, "approved" BOOLEAN, "signed_off" BOOLEAN, "in_z" TIMESTAMP, "out_z" TIMESTAMP)
