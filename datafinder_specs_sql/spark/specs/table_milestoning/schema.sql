CREATE DATABASE IF NOT EXISTS mkt

DROP TABLE IF EXISTS mkt.quotes

CREATE TABLE mkt.quotes (code STRING, amount DOUBLE, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, from_z DATE, thru_z DATE) USING parquet

DROP TABLE IF EXISTS mkt.rates

CREATE TABLE mkt.rates (code STRING, rate DOUBLE, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, valid_from DATE, valid_to DATE) USING parquet

DROP TABLE IF EXISTS mkt.fees

CREATE TABLE mkt.fees (code STRING, amount DOUBLE, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, fee_date DATE) USING parquet
