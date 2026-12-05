SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("id" Nullable(Int32), "name" Nullable(String), "manager_id" Nullable(Int32), "start_date" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "hr"."login_events" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "logged_in_at" Nullable(DateTime64(6))) ENGINE = Memory
