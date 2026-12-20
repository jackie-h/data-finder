-- The schemas and tables that the specs of this suite read. It first drops what an earlier run made, so it can run on any database.
-- Then load the rows of each table from its CSV (suite.json names the CSV of each table; a table with no CSV has no rows).
-- Types are the ones every engine spells the same (INT, VARCHAR, DOUBLE, DATE, TIMESTAMP, BOOLEAN), and VECTOR(n), a vector of n
-- numbers that its CSV writes as [0.5,0.25]: an engine makes it its own array of floats.

DROP SCHEMA IF EXISTS hr CASCADE;

CREATE SCHEMA IF NOT EXISTS hr;
CREATE TABLE hr.employees (id INT, name VARCHAR, manager_id INT, start_date DATE);
CREATE TABLE hr.login_events (id INT, employee_id INT, logged_in_at TIMESTAMP, logged_out_at TIMESTAMP);
CREATE TABLE hr.levels (id INT, employee_id INT, level INT, band INT, in_z TIMESTAMP, out_z TIMESTAMP);
CREATE TABLE hr.salaries (id INT, employee_id INT, salary DECIMAL(10,2), budget DECIMAL(10,2), in_z TIMESTAMP, out_z TIMESTAMP);
CREATE TABLE hr.reviews (id INT, employee_id INT, due_date DATE, reviewed_on DATE, rating DOUBLE, target_rating DOUBLE, approved BOOLEAN, signed_off BOOLEAN, in_z TIMESTAMP, out_z TIMESTAMP);
