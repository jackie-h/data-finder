-- The tables of Legend's test data that the specs of this suite read (from query_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.

DROP SCHEMA IF EXISTS productSchema CASCADE;
CREATE SCHEMA IF NOT EXISTS productSchema;

DROP TABLE IF EXISTS PersonTable;
CREATE TABLE PersonTable (id INT, firstName VARCHAR, lastName VARCHAR, age INT, addressId INT, firmId INT, managerId INT);
DROP TABLE IF EXISTS InteractionTable;
CREATE TABLE InteractionTable (id VARCHAR, sourceId INT, targetId INT, time INT, active VARCHAR);
DROP TABLE IF EXISTS FirmTable;
CREATE TABLE FirmTable (id INT, legalName VARCHAR, addressId INT, ceoId INT);
DROP TABLE IF EXISTS addressTable;
CREATE TABLE addressTable (ID INT, TYPE INT, NAME VARCHAR, STREET VARCHAR, COMMENTS VARCHAR);
DROP TABLE IF EXISTS LocationTable;
CREATE TABLE LocationTable (id INT, personId INT, place VARCHAR, date DATE);
CREATE TABLE productSchema.ProductTable (id INT, name VARCHAR);
CREATE TABLE productSchema.SynonymTable (id INT, prodid INT, type VARCHAR, name VARCHAR);
DROP TABLE IF EXISTS accountTable;
CREATE TABLE accountTable (ID INT, name VARCHAR, createDate DATE);
DROP TABLE IF EXISTS orderTable;
CREATE TABLE orderTable (id INT, prodid INT, accountId INT, quantity DOUBLE, orderDate DATE, settlementDateTime TIMESTAMP);
DROP TABLE IF EXISTS tradeTable;
CREATE TABLE tradeTable (id INT, prodid INT, accountId INT, quantity DOUBLE, tradeDate DATE, settlementDateTime TIMESTAMP);
DROP TABLE IF EXISTS tradeEventTable;
CREATE TABLE tradeEventTable (event_id INT, trade_id INT, eventType VARCHAR, eventDate DATE, person_id INT);
DROP TABLE IF EXISTS placeOfInterestTable;
CREATE TABLE placeOfInterestTable (id INT, locationId INT, name VARCHAR);
DROP TABLE IF EXISTS PERSON_FIRM_DENORM;
CREATE TABLE PERSON_FIRM_DENORM (PERSON_ID INT, PERSON_FIRSTNAME VARCHAR, PERSON_LASTNAME VARCHAR, FIRM_ID INT, FIRM_LEGALNAME VARCHAR, PERSON_ADDRESS_NAME VARCHAR, PERSON_ADDRESS_TYPE INT, FIRM_ADDRESS_NAME VARCHAR, FIRM_ADDRESS_TYPE INT);
