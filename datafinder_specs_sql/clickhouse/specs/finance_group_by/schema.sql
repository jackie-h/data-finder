SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "ref_data"

CREATE DATABASE "ref_data"

DROP DATABASE IF EXISTS "trading"

CREATE DATABASE "trading"

CREATE TABLE "ref_data"."account_master" ("ID" Nullable(Int32), "ACCT_NAME" Nullable(String), "BRANCH_ID" Nullable(Int32), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "ref_data"."branch" ("ID" Nullable(Int32), "CITY" Nullable(String)) ENGINE = Memory

CREATE TABLE "ref_data"."price" ("SYM" Nullable(String), "PRICE" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "trading"."trades" ("sym" Nullable(String), "price" Nullable(Float64), "is_settled" Nullable(Bool), "account_id" Nullable(Int32), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory
