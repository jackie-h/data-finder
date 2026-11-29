SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "main"

CREATE DATABASE "main"

CREATE TABLE "main"."people" ("id" Nullable(Int32), "first_name" Nullable(String), "home" Nullable(String), "firm_name" Nullable(String), "firm_address" Nullable(String)) ENGINE = Memory
