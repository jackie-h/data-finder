SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "main"

CREATE DATABASE "main"

CREATE TABLE "main"."companies" ("id" Nullable(Int32), "name" Nullable(String), "category" Nullable(String), "embedding" Array(Float32)) ENGINE = Memory
