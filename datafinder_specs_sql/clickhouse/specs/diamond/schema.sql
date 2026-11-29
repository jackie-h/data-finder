SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "records"

CREATE DATABASE "records"

CREATE TABLE "records"."items" ("item_id" Nullable(Int32), "created_at" Nullable(String), "updated_at" Nullable(String), "version" Nullable(Int32), "record_name" Nullable(String)) ENGINE = Memory
