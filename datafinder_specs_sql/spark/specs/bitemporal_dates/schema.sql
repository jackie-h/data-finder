CREATE DATABASE IF NOT EXISTS dated

DROP TABLE IF EXISTS dated.quotes

CREATE TABLE dated.quotes (code STRING, amount DOUBLE, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, from_z DATE, thru_z DATE) USING parquet
