CREATE EXTENSION IF NOT EXISTS vector

DROP SCHEMA IF EXISTS "main" CASCADE

CREATE SCHEMA "main"

CREATE TABLE "main"."companies" ("id" INT, "name" VARCHAR, "category" VARCHAR, "embedding" VECTOR(3))
