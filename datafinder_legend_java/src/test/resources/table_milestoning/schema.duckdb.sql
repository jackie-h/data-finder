DROP SCHEMA IF EXISTS mkt CASCADE

CREATE SCHEMA IF NOT EXISTS mkt

CREATE TABLE mkt.quotes (code VARCHAR, amount DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP, from_z DATE, thru_z DATE)

CREATE TABLE mkt.rates (code VARCHAR, rate DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP, valid_from DATE, valid_to DATE)

CREATE TABLE mkt.fees (code VARCHAR, amount DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP, fee_date DATE)
