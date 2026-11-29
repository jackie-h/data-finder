DROP SCHEMA IF EXISTS "main" CASCADE

CREATE SCHEMA "main"

CREATE TABLE "main"."OrderTable" ("id" INT, "prodFk" INT)

CREATE TABLE "main"."ProductTableWithBusinessSnapshotMilestoning" ("id" INT, "name" VARCHAR, "type" VARCHAR, "snapshotDate" DATE)

CREATE TABLE "main"."ProductClassificationTableWithBusinessSnapshotMilestoning" ("type" VARCHAR, "type_description" VARCHAR, "snapshotDate" DATE)
