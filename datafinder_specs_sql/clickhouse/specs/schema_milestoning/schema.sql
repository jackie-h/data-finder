SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "mkt"

CREATE DATABASE "mkt"

DROP DATABASE IF EXISTS "ref"

CREATE DATABASE "ref"

CREATE TABLE "mkt"."quotes" ("code" Nullable(String), "amount" Nullable(Float64), "recorded_from" Nullable(DateTime64(6)), "recorded_to" Nullable(DateTime64(6)), "valid_from" Nullable(Date32), "valid_to" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "ref"."rates" ("code" Nullable(String), "rate" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6)), "from_z" Nullable(Date32), "thru_z" Nullable(Date32)) ENGINE = Memory
