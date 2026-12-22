CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS hr.citizenships

CREATE TABLE hr.citizenships (id INT, employee_id INT, country_code STRING, valid_from DATE, valid_to DATE) USING parquet

DROP TABLE IF EXISTS hr.countries

CREATE TABLE hr.countries (code STRING, name STRING) USING parquet
