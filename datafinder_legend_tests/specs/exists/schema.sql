-- The tables of Legend's test data that the specs of this suite read (from exists_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS mainDenorm;
CREATE TABLE mainDenorm (id INT, name VARCHAR, depName VARCHAR);
