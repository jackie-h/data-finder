SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "mkt"

CREATE DATABASE "mkt"

CREATE TABLE "mkt"."quotes" ("code" Nullable(String), "amount" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6)), "from_z" Nullable(Date32), "thru_z" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "mkt"."rates" ("code" Nullable(String), "rate" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6)), "valid_from" Nullable(Date32), "valid_to" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "mkt"."fees" ("code" Nullable(String), "amount" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6)), "fee_date" Nullable(Date32)) ENGINE = Memory
