CREATE DATABASE IF NOT EXISTS ref_data

CREATE DATABASE IF NOT EXISTS trading

DROP TABLE IF EXISTS ref_data.account_master

CREATE TABLE ref_data.account_master (ID INT, ACCT_NAME STRING, BRANCH_ID INT, DESK_ID INT, in_z TIMESTAMP, out_z TIMESTAMP) USING parquet

DROP TABLE IF EXISTS ref_data.branch

CREATE TABLE ref_data.branch (ID INT, CITY STRING) USING parquet

DROP TABLE IF EXISTS ref_data.desk

CREATE TABLE ref_data.desk (ID INT, NAME STRING) USING parquet

DROP TABLE IF EXISTS ref_data.price

CREATE TABLE ref_data.price (SYM STRING, PRICE DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP) USING parquet

DROP TABLE IF EXISTS trading.trades

CREATE TABLE trading.trades (sym STRING, price DOUBLE, is_settled BOOLEAN, account_id INT NOT NULL, in_z TIMESTAMP, out_z TIMESTAMP) USING parquet

DROP TABLE IF EXISTS trading.contractualposition

CREATE TABLE trading.contractualposition (DATE DATE, QUANTITY DOUBLE, NPV DOUBLE, ACCOUNT_ID INT NOT NULL, in_z TIMESTAMP, out_z TIMESTAMP) USING parquet

DROP TABLE IF EXISTS trading.financialmeasure

CREATE TABLE trading.financialmeasure (DATE DATE, ACCOUNT_ID INT NOT NULL, MEASURE_TYPE STRING, MEASURE_VALUE DECIMAL(18,2), in_z TIMESTAMP, out_z TIMESTAMP) USING parquet
