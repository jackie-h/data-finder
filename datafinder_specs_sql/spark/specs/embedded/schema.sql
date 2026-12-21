CREATE DATABASE IF NOT EXISTS ref_data

CREATE DATABASE IF NOT EXISTS trading

DROP TABLE IF EXISTS ref_data.branch_master

CREATE TABLE ref_data.branch_master (ID INT, CITY STRING) USING parquet

DROP TABLE IF EXISTS ref_data.account_master

CREATE TABLE ref_data.account_master (ID INT, ACCT_NAME STRING, BRANCH_ID INT) USING parquet

DROP TABLE IF EXISTS trading.trades

CREATE TABLE trading.trades (sym STRING, price DOUBLE, is_settled BOOLEAN, account_id INT, in_z TIMESTAMP_NTZ, out_z TIMESTAMP_NTZ, acct_name STRING, branch_city STRING) USING parquet
