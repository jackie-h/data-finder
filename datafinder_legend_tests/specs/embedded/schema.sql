-- The tables of Legend's test data that the specs of this suite read (from embedded_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS PRODUCT_DENORM;
CREATE TABLE PRODUCT_DENORM (PRODUCT_ID INT, PRODUCT_NAME VARCHAR, MARKET_NAME VARCHAR, BOND_DETAILS VARCHAR);
DROP TABLE IF EXISTS BOND_DETAIL;
CREATE TABLE BOND_DETAIL (BOND_ID INT, NOT_SO_GOOD_DETAIL VARCHAR, TYPE VARCHAR, HOLDERID INT);
DROP TABLE IF EXISTS Party;
CREATE TABLE Party (id INT, name VARCHAR);
