DROP TABLE IF EXISTS OrderTable

DROP TABLE IF EXISTS ProductTableWithBusinessSnapshotMilestoning

DROP TABLE IF EXISTS ProductClassificationTableWithBusinessSnapshotMilestoning

CREATE TABLE OrderTable (id INT, prodFk INT)

CREATE TABLE ProductTableWithBusinessSnapshotMilestoning (id INT, name VARCHAR, type VARCHAR, snapshotDate DATE)

CREATE TABLE ProductClassificationTableWithBusinessSnapshotMilestoning (type VARCHAR, type_description VARCHAR, snapshotDate DATE)
