SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("id" Nullable(Int32), "name" Nullable(String), "manager_id" Nullable(Int32), "start_date" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "hr"."login_events" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "logged_in_at" Nullable(DateTime64(6)), "logged_out_at" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "hr"."levels" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "level" Nullable(Int32), "band" Nullable(Int32), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "hr"."salaries" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "salary" Nullable(Decimal(10,2)), "budget" Nullable(Decimal(10,2)), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "hr"."reviews" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "due_date" Nullable(Date32), "reviewed_on" Nullable(Date32), "rating" Nullable(Float64), "target_rating" Nullable(Float64), "approved" Nullable(Bool), "signed_off" Nullable(Bool), "in_z" Nullable(DateTime64(6)), "out_z" Nullable(DateTime64(6))) ENGINE = Memory
