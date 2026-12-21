SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "mkt"

CREATE DATABASE "mkt"

CREATE TABLE "mkt"."prices" ("sym" Nullable(String), "price" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory
