-- The tables of Legend's test data that the specs of this suite read (from embedded_system_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS ProductTable;
CREATE TABLE ProductTable (id INT, name VARCHAR, type VARCHAR, exchange VARCHAR, referenceSystemName VARCHAR, classificationSystemId INT, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS ProductClassificationSystemTable;
CREATE TABLE ProductClassificationSystemTable (id INT, name VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS SystemTable;
CREATE TABLE SystemTable (name VARCHAR);
