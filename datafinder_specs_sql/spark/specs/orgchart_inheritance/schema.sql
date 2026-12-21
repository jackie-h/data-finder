CREATE DATABASE IF NOT EXISTS hr

DROP TABLE IF EXISTS hr.employees

CREATE TABLE hr.employees (emp_id INT, first_name STRING, last_name STRING, email STRING, department STRING, manager_id INT) USING parquet

DROP TABLE IF EXISTS hr.projects

CREATE TABLE hr.projects (project_id INT, name STRING, code STRING, assignee_id INT) USING parquet
