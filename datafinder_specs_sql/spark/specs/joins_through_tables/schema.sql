CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT, name STRING, street STRING, postcode STRING, department_code STRING) USING parquet

DROP TABLE IF EXISTS hr.postcode_areas

CREATE TABLE hr.postcode_areas (postcode STRING, country_code STRING) USING parquet

DROP TABLE IF EXISTS hr.countries

CREATE TABLE hr.countries (code STRING, name STRING) USING parquet

DROP TABLE IF EXISTS hr.projects

CREATE TABLE hr.projects (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS hr.assignments

CREATE TABLE hr.assignments (employee_id INT, project_id INT) USING parquet

DROP TABLE IF EXISTS hr.departments

CREATE TABLE hr.departments (code STRING, cost_centre_code STRING) USING parquet

DROP TABLE IF EXISTS hr.cost_centres

CREATE TABLE hr.cost_centres (code STRING, site_code STRING) USING parquet

DROP TABLE IF EXISTS hr.sites

CREATE TABLE hr.sites (code STRING, name STRING) USING parquet

DROP TABLE IF EXISTS hr.citizenships

CREATE TABLE hr.citizenships (id INT, employee_id INT, country_code STRING, valid_from DATE, valid_to DATE) USING parquet
