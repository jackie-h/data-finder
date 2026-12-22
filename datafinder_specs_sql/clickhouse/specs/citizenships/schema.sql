SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."citizenships" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "country_code" Nullable(String), "valid_from" Nullable(Date32), "valid_to" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "hr"."countries" ("code" Nullable(String), "name" Nullable(String)) ENGINE = Memory
