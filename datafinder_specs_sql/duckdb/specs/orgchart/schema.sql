DROP SCHEMA IF EXISTS hr CASCADE

CREATE SCHEMA IF NOT EXISTS hr

CREATE TABLE hr.employees (id INT, name VARCHAR, manager_id INT, start_date DATE, last_login TIMESTAMP)
