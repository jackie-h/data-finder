-- The tables of Legend's test data that the specs of this suite read (from processing_snapshot_data.sql, run on H2 as Legend runs it). It first drops what an earlier run made,
-- so it can run on any database. suite.json names the CSV of the rows of each table.


DROP TABLE IF EXISTS OrderTable;
CREATE TABLE OrderTable (orderDate TIMESTAMP, id INT, prodFk INT);
DROP TABLE IF EXISTS ProductTableWithProcessingSnapshotMilestoning;
CREATE TABLE ProductTableWithProcessingSnapshotMilestoning (id INT, name VARCHAR, type VARCHAR, snapshotDate DATE);
DROP TABLE IF EXISTS ProductClassificationTableWithProcessingSnapshotMilestoning;
CREATE TABLE ProductClassificationTableWithProcessingSnapshotMilestoning (type VARCHAR, type_description VARCHAR, snapshotDate DATE);
