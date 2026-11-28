-- The tables of Legend's test data that the specs of this suite read (from org_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS orgTable;
CREATE TABLE orgTable (id INT, filterVal INT, parentId INT, name VARCHAR);
DROP TABLE IF EXISTS otherTable;
CREATE TABLE otherTable (orgTableId INT, filterVal INT);
