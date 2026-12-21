CREATE DATABASE IF NOT EXISTS main

DROP TABLE IF EXISTS main.OrderTable

CREATE TABLE main.OrderTable (id INT, prodFk INT) USING parquet

DROP TABLE IF EXISTS main.ProductTableWithBusinessSnapshotMilestoning

CREATE TABLE main.ProductTableWithBusinessSnapshotMilestoning (id INT, name STRING, type STRING, snapshotDate DATE) USING parquet

DROP TABLE IF EXISTS main.ProductClassificationTableWithBusinessSnapshotMilestoning

CREATE TABLE main.ProductClassificationTableWithBusinessSnapshotMilestoning (type STRING, type_description STRING, snapshotDate DATE) USING parquet
