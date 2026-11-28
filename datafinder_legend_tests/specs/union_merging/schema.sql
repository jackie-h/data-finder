-- The tables of Legend's test data that the specs of this suite read (from union_merging_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS aTable1;
CREATE TABLE aTable1 (pk INT, fk INT);
DROP TABLE IF EXISTS aTable2;
CREATE TABLE aTable2 (pk INT, fk INT);
DROP TABLE IF EXISTS bTable1;
CREATE TABLE bTable1 (pk INT, fk INT);
DROP TABLE IF EXISTS bTable2;
CREATE TABLE bTable2 (pk INT, fk INT);
DROP TABLE IF EXISTS cTable1;
CREATE TABLE cTable1 (pk INT, c1 VARCHAR, c2 VARCHAR, fk INT);
DROP TABLE IF EXISTS cTable2;
CREATE TABLE cTable2 (pk INT, c1 VARCHAR, c2 VARCHAR, fk INT);
DROP TABLE IF EXISTS dTable1;
CREATE TABLE dTable1 (pk INT, fk INT);
DROP TABLE IF EXISTS dTable2;
CREATE TABLE dTable2 (pk INT, fk INT);
