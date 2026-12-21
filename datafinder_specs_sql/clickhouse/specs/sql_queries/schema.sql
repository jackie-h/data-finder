SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "org"

CREATE DATABASE "org"

CREATE TABLE "org"."people" ("person_id" Nullable(Int32), "first_name" Nullable(String), "age" Nullable(Int32), "firm_id" Nullable(Int32), "firm_name" Nullable(String)) ENGINE = Memory

CREATE TABLE "org"."firms" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "org"."trades" ("acc_num" Nullable(Int32), "gsn" Nullable(String), "qty" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "org"."rates" ("code" Nullable(String), "amount" Nullable(Float64), "from_z" Nullable(Date32), "thru_z" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "org"."quotes" ("code" Nullable(String), "amount" Nullable(Float64), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6)), "from_z" Nullable(Date32), "thru_z" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "org"."holders" ("id" Nullable(Int32), "rate_code" Nullable(String)) ENGINE = Memory

CREATE TABLE "org"."units" ("unit_id" Nullable(Int32), "name" Nullable(String), "parent_id" Nullable(Int32), "active" Nullable(Int32)) ENGINE = Memory
