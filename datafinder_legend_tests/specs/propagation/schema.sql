-- The tables of Legend's test data that the specs of this suite read (from propagation_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS ProductTable;
CREATE TABLE ProductTable (id INT, referenceSystemName VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS NewActivityInfoTable;
CREATE TABLE NewActivityInfoTable (productId INT, created_by VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS CancelActivitiesTable;
CREATE TABLE CancelActivitiesTable (productId INT, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS SystemTable;
CREATE TABLE SystemTable (name VARCHAR);
DROP TABLE IF EXISTS SystemDescriptionTable;
CREATE TABLE SystemDescriptionTable (systemName VARCHAR, description VARCHAR, from_z DATE, thru_z DATE);
