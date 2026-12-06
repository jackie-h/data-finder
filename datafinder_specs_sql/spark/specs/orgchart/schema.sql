CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT, name STRING, manager_id INT, start_date DATE) USING parquet

DROP TABLE IF EXISTS hr.login_events

CREATE TABLE hr.login_events (id INT, employee_id INT, logged_in_at TIMESTAMP_NTZ) USING parquet
