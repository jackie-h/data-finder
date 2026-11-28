-- The tables of Legend's test data that the specs of this suite read (from group_by_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS TRADE;
CREATE TABLE TRADE (TRADE_ID INT, ACC_NUM INT, GSN VARCHAR, PRODUCT_ID INT, QTY INT);
DROP TABLE IF EXISTS PRODUCT;
CREATE TABLE PRODUCT (ID INT, DESCRIPTION VARCHAR);
DROP TABLE IF EXISTS PRODUCT_EXPLODED;
CREATE TABLE PRODUCT_EXPLODED (TRADEABLE_ID INT, PRODUCT_ID INT, DESCRIPTION VARCHAR, TRADEABLE VARCHAR, ACTIVE INT);
