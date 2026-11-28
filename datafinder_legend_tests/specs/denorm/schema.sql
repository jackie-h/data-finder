-- The tables of Legend's test data that the specs of this suite read (from denorm_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS PERSON_FIRM_DENORM;
CREATE TABLE PERSON_FIRM_DENORM (PERSON_ID INT, PERSON_FIRSTNAME VARCHAR, PERSON_LASTNAME VARCHAR, FIRM_ID INT, FIRM_LEGALNAME VARCHAR, PERSON_ADDRESS_NAME VARCHAR, PERSON_ADDRESS_TYPE INT, FIRM_ADDRESS_NAME VARCHAR, FIRM_ADDRESS_TYPE INT);
