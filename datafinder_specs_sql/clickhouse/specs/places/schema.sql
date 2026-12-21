SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "geo"

CREATE DATABASE "geo"

CREATE TABLE "geo"."people" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "geo"."regions" ("id" Nullable(Int32), "name" Nullable(String)) ENGINE = Memory

CREATE TABLE "geo"."locations" ("id" Nullable(Int32), "place" Nullable(String), "visits" Nullable(Int32), "person_id" Nullable(Int32), "region_id" Nullable(Int32)) ENGINE = Memory
