-- The schemas and tables that the specs of this suite read. It first drops what an earlier run made, so it can run on any database.
-- Then load the rows of each table from its CSV (suite.json names the CSV of each table; a table with no CSV has no rows).
-- Types are the ones every engine spells the same (INT, VARCHAR, DOUBLE, DATE, TIMESTAMP, BOOLEAN), and VECTOR(n), a vector of n
-- numbers that its CSV writes as [0.5,0.25]: an engine makes it its own array of floats.

DROP SCHEMA IF EXISTS hr CASCADE;

CREATE SCHEMA IF NOT EXISTS hr;
CREATE TABLE hr.employees (id INT, name VARCHAR, street VARCHAR, postcode VARCHAR, department_code VARCHAR);
CREATE TABLE hr.postcode_areas (postcode VARCHAR, country_code VARCHAR);
CREATE TABLE hr.countries (code VARCHAR, name VARCHAR);
CREATE TABLE hr.projects (id INT, name VARCHAR);
CREATE TABLE hr.assignments (employee_id INT, project_id INT);
CREATE TABLE hr.departments (code VARCHAR, cost_centre_code VARCHAR);
CREATE TABLE hr.cost_centres (code VARCHAR, site_code VARCHAR);
CREATE TABLE hr.sites (code VARCHAR, name VARCHAR);
CREATE TABLE hr.citizenships (id INT, employee_id INT, country_code VARCHAR, valid_from DATE, valid_to DATE);
