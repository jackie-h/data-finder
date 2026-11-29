CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT, name STRING, street STRING, home_country INT, citizen_ref INT) USING parquet

DROP TABLE IF EXISTS hr.country_refs

CREATE TABLE hr.country_refs (ref INT, code STRING, valid_from DATE, valid_to DATE) USING parquet

DROP TABLE IF EXISTS hr.countries

CREATE TABLE hr.countries (code STRING, name STRING) USING parquet
