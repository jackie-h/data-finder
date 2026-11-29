SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "dated"

CREATE DATABASE "dated"

CREATE TABLE "dated"."quotes" ("code" Nullable(String), "amount" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6)), "from_z" Nullable(Date32), "thru_z" Nullable(Date32)) ENGINE = Memory
