CREATE DATABASE IF NOT EXISTS org

DROP TABLE IF EXISTS org.people

CREATE TABLE org.people (person_id INT, first_name STRING, age INT, firm_id INT, firm_name STRING) USING parquet

DROP TABLE IF EXISTS org.firms

CREATE TABLE org.firms (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS org.trades

CREATE TABLE org.trades (acc_num INT, gsn STRING, qty INT) USING parquet

DROP TABLE IF EXISTS org.rates

CREATE TABLE org.rates (code STRING, amount DOUBLE, from_z DATE, thru_z DATE) USING parquet

DROP TABLE IF EXISTS org.quotes

CREATE TABLE org.quotes (code STRING, amount DOUBLE, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, from_z DATE, thru_z DATE) USING parquet

DROP TABLE IF EXISTS org.holders

CREATE TABLE org.holders (id INT, rate_code STRING) USING parquet

DROP TABLE IF EXISTS org.units

CREATE TABLE org.units (unit_id INT, name STRING, parent_id INT, active INT) USING parquet
