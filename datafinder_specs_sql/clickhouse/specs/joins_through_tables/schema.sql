SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "hr"

CREATE DATABASE "hr"

CREATE TABLE "hr"."employees" ("id" Nullable(Int32), "name" Nullable(String), "street" Nullable(String), "postcode" Nullable(String), "department_code" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."postcode_areas" ("postcode" Nullable(String), "country_code" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."countries" ("code" Nullable(String), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."projects" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."assignments" ("employee_id" Nullable(Int32), "project_id" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "hr"."departments" ("code" Nullable(String), "cost_centre_code" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."cost_centres" ("code" Nullable(String), "site_code" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."sites" ("code" Nullable(String), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "hr"."citizenships" ("id" Nullable(Int32), "employee_id" Nullable(Int32), "country_code" Nullable(String), "valid_from" Nullable(Date32), "valid_to" Nullable(Date32)) ENGINE = Memory
