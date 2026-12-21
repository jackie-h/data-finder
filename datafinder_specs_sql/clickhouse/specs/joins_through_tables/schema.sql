SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("id" Nullable(Int32), "name" Nullable(String), "street" Nullable(String), "home_country" Nullable(Int32), "citizen_ref" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "hr"."country_refs" ("ref" Nullable(Int32), "code" Nullable(String), "valid_from" Nullable(Date32), "valid_to" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "hr"."countries" ("code" Nullable(String), "name" Nullable(String)) ENGINE = Memory
