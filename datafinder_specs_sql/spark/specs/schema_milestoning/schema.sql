CREATE DATABASE IF NOT EXISTS mkt

CREATE DATABASE IF NOT EXISTS ref

DROP TABLE IF EXISTS mkt.quotes

CREATE TABLE mkt.quotes (code STRING, amount DOUBLE, recorded_from TIMESTAMP_NTZ, recorded_to TIMESTAMP_NTZ, valid_from DATE, valid_to DATE) USING parquet

DROP TABLE IF EXISTS ref.rates

CREATE TABLE ref.rates (code STRING, rate DOUBLE, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, from_z DATE, thru_z DATE) USING parquet
