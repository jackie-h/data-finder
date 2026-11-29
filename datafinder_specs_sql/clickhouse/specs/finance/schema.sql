SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "ref_data"

CREATE DATABASE "ref_data"

DROP DATABASE IF EXISTS "trading"

CREATE DATABASE "trading"

CREATE TABLE "ref_data"."account_master" ("ID" Nullable(Int32), "ACCT_NAME" Nullable(String), "BRANCH_ID" Nullable(Int32), "DESK_ID" Nullable(Int32), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "ref_data"."branch" ("ID" Nullable(Int32), "CITY" Nullable(String)) ENGINE = Memory

CREATE TABLE "ref_data"."desk" ("ID" Nullable(Int32), "NAME" Nullable(String)) ENGINE = Memory

CREATE TABLE "ref_data"."price" ("SYM" Nullable(String), "PRICE" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "trading"."trades" ("sym" Nullable(String), "price" Nullable(Float64), "is_settled" Nullable(Bool), "account_id" Nullable(Int32), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "trading"."contractualposition" ("DATE" Nullable(Date32), "QUANTITY" Nullable(Float64), "NPV" Nullable(Float64), "ACCOUNT_ID" Nullable(Int32), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "trading"."financialmeasure" ("DATE" Nullable(Date32), "ACCOUNT_ID" Nullable(Int32), "MEASURE_TYPE" Nullable(String), "MEASURE_VALUE" Nullable(Decimal(18,2)), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory
