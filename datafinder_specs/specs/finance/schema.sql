-- The schemas and tables that the specs of this suite read. It first drops what an earlier run made, so it can run on any database.
-- Then load the rows of each table from its CSV (suite.json names the CSV of each table; a table with no CSV has no rows).
-- A column can be PRIMARY KEY or NOT NULL, the only constraints (each engine writes them as it can: ClickHouse and Spark have no primary key). A milestoned table
-- repeats its business key, so account_master and price have it NOT NULL and not PRIMARY KEY. The account of a trade, a position and a measure is required
-- (multiplicity 1).
-- Types are the ones every engine spells the same (INT, VARCHAR, DOUBLE, DATE, TIMESTAMP, BOOLEAN), DECIMAL(p,s) and VECTOR(n), a vector of n
-- numbers that its CSV writes as [0.5,0.25]: an engine makes it its own array of floats.

DROP SCHEMA IF EXISTS reporting CASCADE;
DROP SCHEMA IF EXISTS trading CASCADE;
DROP SCHEMA IF EXISTS ref_data CASCADE;

CREATE SCHEMA IF NOT EXISTS trading;
CREATE SCHEMA IF NOT EXISTS ref_data;
CREATE TABLE ref_data.account_master (ID INT NOT NULL, ACCT_NAME VARCHAR, BRANCH_ID INT, DESK_ID INT, in_z TIMESTAMP, out_z TIMESTAMP);
CREATE TABLE ref_data.branch (ID INT PRIMARY KEY, CITY VARCHAR);
CREATE TABLE ref_data.desk (ID INT PRIMARY KEY, NAME VARCHAR);
CREATE TABLE ref_data.price (SYM VARCHAR NOT NULL, PRICE DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP);
CREATE TABLE trading.trades (sym VARCHAR, price DOUBLE, is_settled BOOLEAN, account_id INT NOT NULL, in_z TIMESTAMP, out_z TIMESTAMP);
CREATE TABLE trading.contractualposition (DATE DATE, QUANTITY DOUBLE, NPV DOUBLE, ACCOUNT_ID INT NOT NULL, in_z TIMESTAMP, out_z TIMESTAMP);
CREATE TABLE trading.financialmeasure (DATE DATE, ACCOUNT_ID INT NOT NULL, MEASURE_TYPE VARCHAR, MEASURE_VALUE DECIMAL(18,2), in_z TIMESTAMP, out_z TIMESTAMP);
