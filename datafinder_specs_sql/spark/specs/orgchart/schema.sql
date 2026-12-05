CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT NOT NULL, name STRING NOT NULL, manager_id INT, start_date DATE) USING parquet
