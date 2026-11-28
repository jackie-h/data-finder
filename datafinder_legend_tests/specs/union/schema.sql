-- The tables of Legend's test data that the specs of this suite read (from union_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS PersonSet1;
CREATE TABLE PersonSet1 (ID INT, firstName_s1 VARCHAR, lastName_s1 VARCHAR, FirmID INT, ADDRESSID INT, NICKNAME VARCHAR);
DROP TABLE IF EXISTS PersonSet2;
CREATE TABLE PersonSet2 (ID INT, firstName_s2 VARCHAR, lastName_s2 VARCHAR, FirmID INT, ADDRESSID INT);
DROP TABLE IF EXISTS Firm;
CREATE TABLE Firm (id INT, name VARCHAR);
DROP TABLE IF EXISTS FirmSet1;
CREATE TABLE FirmSet1 (id INT, name VARCHAR, NICKNAME VARCHAR);
DROP TABLE IF EXISTS FirmSet2;
CREATE TABLE FirmSet2 (id INT, name VARCHAR);
DROP TABLE IF EXISTS PersonExtension;
CREATE TABLE PersonExtension (ID INT, otherLastName VARCHAR);
DROP TABLE IF EXISTS PersonFirmSet1;
CREATE TABLE PersonFirmSet1 (ID INT, lastName_s1 VARCHAR, Firm1 VARCHAR);
DROP TABLE IF EXISTS PersonFirmSet2;
CREATE TABLE PersonFirmSet2 (ID INT, lastName_s2 VARCHAR, Firm2 VARCHAR);
DROP TABLE IF EXISTS PersonFirmSet1Firm;
CREATE TABLE PersonFirmSet1Firm (id INT, FirmJ1 VARCHAR);
DROP TABLE IF EXISTS AddressSet1;
CREATE TABLE AddressSet1 (id INT, name VARCHAR);
DROP TABLE IF EXISTS AddressSet2;
CREATE TABLE AddressSet2 (id INT, name VARCHAR);
DROP TABLE IF EXISTS PersonAdditional;
CREATE TABLE PersonAdditional (ID INT, extrainfo VARCHAR, otherName VARCHAR);
DROP TABLE IF EXISTS PersonMaster;
CREATE TABLE PersonMaster (ID INT, lastName VARCHAR, FirmID INT);
