CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT, name STRING, manager_id INT, start_date DATE, last_login TIMESTAMP) USING parquet
