DROP SCHEMA IF EXISTS "org" CASCADE

CREATE SCHEMA "org"

CREATE TABLE "org"."firms" ("id" INT, "legal_name" VARCHAR, "flag" INT)

CREATE TABLE "org"."persons" ("id" INT, "first_name" VARCHAR, "flag" INT, "firm_id" INT)

CREATE TABLE "org"."memberships" ("person_id" INT, "firm_id" INT, "active" INT)

CREATE TABLE "org"."staff" ("id" INT, "name" VARCHAR, "manager_id" INT, "active" INT)
