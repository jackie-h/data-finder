CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (id INT, name STRING, manager_id INT, start_date DATE) USING parquet

DROP TABLE IF EXISTS hr.login_events

CREATE TABLE hr.login_events (id INT, employee_id INT, logged_in_at TIMESTAMP_NTZ, logged_out_at TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS hr.levels

CREATE TABLE hr.levels (id INT, employee_id INT, level INT, band INT, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS hr.salaries

CREATE TABLE hr.salaries (id INT, employee_id INT, salary DECIMAL(10,2), budget DECIMAL(10,2), in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS hr.reviews

CREATE TABLE hr.reviews (id INT, employee_id INT, due_date DATE, reviewed_on DATE, rating DOUBLE, target_rating DOUBLE, approved BOOLEAN, signed_off BOOLEAN, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ) USING parquet
