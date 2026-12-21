CREATE DATABASE IF NOT EXISTS main

DROP TABLE IF EXISTS main.companies

CREATE TABLE main.companies (id INT, name STRING, category STRING, embedding ARRAY<FLOAT>) USING parquet
