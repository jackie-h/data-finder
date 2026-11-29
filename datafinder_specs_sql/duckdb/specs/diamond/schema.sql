DROP SCHEMA IF EXISTS records CASCADE

CREATE SCHEMA IF NOT EXISTS records

CREATE TABLE records.items ( item_id INT, created_at VARCHAR, updated_at VARCHAR, version INT, record_name VARCHAR )
