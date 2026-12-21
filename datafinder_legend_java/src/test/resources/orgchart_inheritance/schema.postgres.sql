DROP SCHEMA IF EXISTS "hr" CASCADE

CREATE SCHEMA "hr"

CREATE TABLE "hr"."employees" ("emp_id" INT, "first_name" VARCHAR, "last_name" VARCHAR, "email" VARCHAR, "department" VARCHAR, "manager_id" INT)

CREATE TABLE "hr"."projects" ("project_id" INT, "name" VARCHAR, "code" VARCHAR, "assignee_id" INT)
