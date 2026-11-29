CREATE DATABASE IF NOT EXISTS mkt

DROP TABLE IF EXISTS mkt.quotes

CREATE TABLE mkt.quotes (code STRING, amount DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP, from_z DATE, thru_z DATE) USING parquet
