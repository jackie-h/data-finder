-- The schemas and tables that the specs of this suite read. It first drops what an earlier run made, so it can run on any database.
-- Then load the rows of each table from its CSV (suite.json names the CSV of each table; a table with no CSV has no rows).
-- A column can be PRIMARY KEY or NOT NULL, the only constraints (each engine writes them as it can: ClickHouse and Spark have no primary key).
-- Types are the ones every engine spells the same (INT, VARCHAR, DOUBLE, DATE, TIMESTAMP, BOOLEAN), and VECTOR(n), a vector of n
-- numbers that its CSV writes as [0.5,0.25]: an engine makes it its own array of floats.

DROP SCHEMA IF EXISTS hr CASCADE;

CREATE SCHEMA IF NOT EXISTS hr;
CREATE TABLE hr.employees (id INT PRIMARY KEY, name VARCHAR NOT NULL, manager_id INT, start_date DATE);
