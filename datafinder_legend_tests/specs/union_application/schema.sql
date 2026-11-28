-- The tables of Legend's test data that the specs of this suite read (from union_application_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS ApplicationsSet1;
CREATE TABLE ApplicationsSet1 (date DATE, personID INT, firstName_s1 VARCHAR, lastName_s1 VARCHAR, nickName_s1 VARCHAR, firmID INT, firm_legalName_s1 VARCHAR, firm_nickName_s1 VARCHAR);
DROP TABLE IF EXISTS PersonSet1;
CREATE TABLE PersonSet1 (ID INT, NICKNAME VARCHAR);
DROP TABLE IF EXISTS FirmSet1;
CREATE TABLE FirmSet1 (ID INT, NICKNAME VARCHAR);
