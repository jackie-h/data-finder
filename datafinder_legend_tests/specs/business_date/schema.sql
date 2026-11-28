-- The tables of Legend's test data that the specs of this suite read (from business_date_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS OrderTable;
CREATE TABLE OrderTable (orderDate DATE, id INT, prodFk INT);
DROP TABLE IF EXISTS ProductTable;
CREATE TABLE ProductTable (id INT, name VARCHAR, type VARCHAR, exchange VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS ProductClassificationTable;
CREATE TABLE ProductClassificationTable (type VARCHAR, type_description VARCHAR, system VARCHAR, exchange VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS ProductSynonymTable;
CREATE TABLE ProductSynonymTable (prodId INT, name VARCHAR, synonym VARCHAR, type VARCHAR, createdBy VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS ProductExchangeTable;
CREATE TABLE ProductExchangeTable (name VARCHAR, city VARCHAR, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS OrderToSystemADescriptions;
CREATE TABLE OrderToSystemADescriptions (orderId INT, systemADescriptionId INT, from_z DATE, thru_z DATE);
DROP TABLE IF EXISTS SystemAOrderDescriptionTable;
CREATE TABLE SystemAOrderDescriptionTable (descriptionId INT, description VARCHAR);
DROP TABLE IF EXISTS OrderDescriptionTable;
CREATE TABLE OrderDescriptionTable (id INT, description VARCHAR);
DROP TABLE IF EXISTS StockProductTable;
CREATE TABLE StockProductTable (id INT, from_z DATE, thru_z DATE);
