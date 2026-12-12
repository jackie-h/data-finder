DROP SCHEMA IF EXISTS hr CASCADE

CREATE SCHEMA IF NOT EXISTS hr

CREATE TABLE hr.employees (id INT, name VARCHAR, manager_id INT, start_date DATE, review_date DATE, level INT, band INT, rating DOUBLE, target_rating DOUBLE, salary DECIMAL(10,2), budget DECIMAL(10,2))

CREATE TABLE hr.login_events (id INT, employee_id INT, logged_in_at TIMESTAMP, logged_out_at TIMESTAMP)
