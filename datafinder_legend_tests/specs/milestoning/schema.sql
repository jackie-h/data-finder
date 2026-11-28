-- The tables of Legend's test data that the specs of this suite read (from milestoning_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS OrderTable;
CREATE TABLE OrderTable (orderDate DATE, id INT, prodFk INT);
DROP TABLE IF EXISTS ProductTable;
CREATE TABLE ProductTable (id INT, name VARCHAR, type VARCHAR, exchange VARCHAR, referenceSystemName VARCHAR, classificationSystemId INT, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS BiTemporalProductTable;
CREATE TABLE BiTemporalProductTable (id INT, type VARCHAR, in_z DATE, out_z DATE, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS BiTemporalLocationTable;
CREATE TABLE BiTemporalLocationTable (id INT, kerberos VARCHAR, place VARCHAR, in_z DATE, out_z DATE, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS ProductClassificationTable;
CREATE TABLE ProductClassificationTable (type VARCHAR, type_description VARCHAR, system VARCHAR, exchange VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS BiTemporalProductClassificationTable;
CREATE TABLE BiTemporalProductClassificationTable (type VARCHAR, type_description VARCHAR, system VARCHAR, exchange VARCHAR, in_z DATE, out_z DATE, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS TraderTable;
CREATE TABLE TraderTable (kerberos VARCHAR, in_z DATE, out_z DATE);
