SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("id" Int32, "name" String, "manager_id" Nullable(Int32), "start_date" Nullable(Date32)) ENGINE = Memory
