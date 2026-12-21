SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("emp_id" Nullable(Int32), "first_name" Nullable(String), "last_name" Nullable(String), "email" Nullable(String), "department" Nullable(String), "manager_id" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "hr"."projects" ("project_id" Nullable(Int32), "name" Nullable(String), "code" Nullable(String), "assignee_id" Nullable(Int32)) ENGINE = Memory
