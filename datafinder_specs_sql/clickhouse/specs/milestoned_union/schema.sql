SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "main"

CREATE DATABASE "main"

CREATE TABLE "main"."OrderTable" ("id" Nullable(Int32), "prodFk" Nullable(Int32)) ENGINE = Memory

CREATE TABLE "main"."ProductTableWithBusinessSnapshotMilestoning" ("id" Nullable(Int32), "name" Nullable(String), "type" Nullable(String), "snapshotDate" Nullable(Date32)) ENGINE = Memory

CREATE TABLE "main"."ProductClassificationTableWithBusinessSnapshotMilestoning" ("type" Nullable(String), "type_description" Nullable(String), "snapshotDate" Nullable(Date32)) ENGINE = Memory
