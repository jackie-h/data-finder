CREATE DATABASE IF NOT EXISTS mkt

DROP TABLE IF EXISTS mkt.quotes

CREATE TABLE mkt.quotes (id INT, symbol STRING, price DOUBLE, taken_at TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS mkt.positions

CREATE TABLE mkt.positions (id INT, symbol STRING) USING parquet
