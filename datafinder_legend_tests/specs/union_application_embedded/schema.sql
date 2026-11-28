-- The tables of Legend's test data that the specs of this suite read (from union_application_embedded_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS ApplicationsSet1;
CREATE TABLE ApplicationsSet1 (date DATE, personID INT, firstName_s1 VARCHAR, lastName_s1 VARCHAR, nickName_s1 VARCHAR, person_address_s1 VARCHAR, firmID INT, firm_legalName_s1 VARCHAR, firm_nickName_s1 VARCHAR, firm_address_s1 VARCHAR);
DROP TABLE IF EXISTS ApplicationsSet2;
CREATE TABLE ApplicationsSet2 (date DATE, firstName VARCHAR, lastName VARCHAR, nickName VARCHAR, person_address_s2 VARCHAR, firm_legalName VARCHAR, firm_nickName VARCHAR, firm_address_s2 VARCHAR);
