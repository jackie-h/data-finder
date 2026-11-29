SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "ranged"

CREATE DATABASE "ranged"

CREATE TABLE "ranged"."rates" ("code" Nullable(String), "amount" Nullable(Float64), "from_z" Nullable(Date32), "thru_z" Nullable(Date32)) ENGINE = Memory
