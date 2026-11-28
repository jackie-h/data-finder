-- The tables of Legend's test data that the specs of this suite read (from advanced_join_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS PersonTable;
CREATE TABLE PersonTable (id INT, firstName VARCHAR, lastName VARCHAR, addressId INT, firmId INT, flag INT, AGE INT);
DROP TABLE IF EXISTS FirmTable;
CREATE TABLE FirmTable (id INT, legalName VARCHAR, addressId INT, flag INT);
DROP TABLE IF EXISTS firmPersonBridgeTable;
CREATE TABLE firmPersonBridgeTable (FIRM_ID INT, PERSON_ID INT);
