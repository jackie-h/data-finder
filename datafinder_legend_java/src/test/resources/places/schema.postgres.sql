DROP SCHEMA IF EXISTS "geo" CASCADE

CREATE SCHEMA "geo"

CREATE TABLE "geo"."people" ("id" INT, "name" VARCHAR)

CREATE TABLE "geo"."regions" ("id" INT, "name" VARCHAR)

CREATE TABLE "geo"."locations" ("id" INT, "place" VARCHAR, "visits" INT, "person_id" INT, "region_id" INT)
