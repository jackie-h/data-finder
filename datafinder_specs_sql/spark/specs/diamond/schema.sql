CREATE DATABASE IF NOT EXISTS records

DROP TABLE IF EXISTS records.items

CREATE TABLE records.items (item_id INT, created_at STRING, updated_at STRING, version INT, record_name STRING) USING parquet
