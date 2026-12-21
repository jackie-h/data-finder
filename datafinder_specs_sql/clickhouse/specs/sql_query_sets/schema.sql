SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "org"

CREATE DATABASE "org"

CREATE TABLE "org"."retail_customers" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "org"."corporate_customers" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "org"."orders" ("id" Nullable(Int32), "customer_id" Nullable(Int32), "amount" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "org"."applications_a" ("id" Nullable(Int32), "first_name" Nullable(String), "nick_name" Nullable(String), "home" Nullable(String), "firm_name" Nullable(String)) ENGINE = Memory

CREATE TABLE "org"."applications_b" ("id" Nullable(Int32), "given_name" Nullable(String), "known_as" Nullable(String), "address" Nullable(String)) ENGINE = Memory
