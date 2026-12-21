CREATE DATABASE IF NOT EXISTS ranged

DROP TABLE IF EXISTS ranged.rates

CREATE TABLE ranged.rates (code STRING, amount DOUBLE, from_z DATE, thru_z DATE) USING parquet
