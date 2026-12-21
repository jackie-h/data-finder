CREATE DATABASE IF NOT EXISTS geo

DROP TABLE IF EXISTS geo.people

CREATE TABLE geo.people (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS geo.regions

CREATE TABLE geo.regions (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS geo.locations

CREATE TABLE geo.locations (id INT, place STRING, visits INT, person_id INT, region_id INT) USING parquet
