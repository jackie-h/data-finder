-- The tables of Legend's test data that the specs of this suite read (from distinct_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS ACCOUNT_INFO;
CREATE TABLE ACCOUNT_INFO (id INT, ACC_NUM INT, ACCT_NAME VARCHAR, IF_CODE INT, IF_NAME VARCHAR, IF_TYPE VARCHAR, DESKHEAD_ID INT, DESKHEAD_NAME VARCHAR);
DROP TABLE IF EXISTS IF_OTHER_INFO;
CREATE TABLE IF_OTHER_INFO (IF_CODE INT, IF_OTHER_NAME VARCHAR);
