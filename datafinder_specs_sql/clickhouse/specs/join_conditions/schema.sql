SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "org"

CREATE DATABASE "org"

CREATE TABLE "org"."firms" ("id" Nullable(Int32), "legal_name" Nullable(String), "flag" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "org"."persons" ("id" Nullable(Int32), "first_name" Nullable(String), "flag" Nullable(Int32), "firm_id" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "org"."memberships" ("person_id" Nullable(Int32), "firm_id" Nullable(Int32), "active" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "org"."staff" ("id" Nullable(Int32), "name" Nullable(String), "manager_id" Nullable(Int32), "active" Nullable(Int32)) ENGINE = Memory
