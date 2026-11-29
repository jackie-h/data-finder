CREATE DATABASE IF NOT EXISTS main

DROP TABLE IF EXISTS main.people

CREATE TABLE main.people (id INT, first_name STRING, home STRING, firm_name STRING, firm_address STRING) USING parquet
