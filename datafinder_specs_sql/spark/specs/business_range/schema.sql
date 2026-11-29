CREATE DATABASE IF NOT EXISTS mkt

DROP TABLE IF EXISTS mkt.rates

CREATE TABLE mkt.rates (code STRING, amount DOUBLE, from_z DATE, thru_z DATE) USING parquet
