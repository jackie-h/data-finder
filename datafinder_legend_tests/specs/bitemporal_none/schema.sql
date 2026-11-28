-- The tables of Legend's test data that the specs of this suite read (from bitemporal_none_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS OrderTable;
CREATE TABLE OrderTable (orderDate DATE, id INT, prodFk INT);
DROP TABLE IF EXISTS ProductTableNoMilestoning;
CREATE TABLE ProductTableNoMilestoning (id INT, name VARCHAR, type VARCHAR, exchange VARCHAR, referenceSystemName VARCHAR, classificationSystemId INT);
DROP TABLE IF EXISTS ProductClassificationTableNoMilestoning;
CREATE TABLE ProductClassificationTableNoMilestoning (type VARCHAR, type_description VARCHAR, system VARCHAR, exchange VARCHAR);
