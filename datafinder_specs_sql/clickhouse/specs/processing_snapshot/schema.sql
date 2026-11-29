SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "mkt"

CREATE DATABASE "mkt"

CREATE TABLE "mkt"."quotes" ("id" Nullable(Int32), "symbol" Nullable(String), "price" Nullable(Float64), "taken_at" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "mkt"."positions" ("id" Nullable(Int32), "symbol" Nullable(String)) ENGINE = Memory
