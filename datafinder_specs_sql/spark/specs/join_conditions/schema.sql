CREATE DATABASE IF NOT EXISTS org

DROP TABLE IF EXISTS org.firms

CREATE TABLE org.firms (id INT, legal_name STRING, flag INT) USING parquet

DROP TABLE IF EXISTS org.persons

CREATE TABLE org.persons (id INT, first_name STRING, flag INT, firm_id INT) USING parquet

DROP TABLE IF EXISTS org.memberships

CREATE TABLE org.memberships (person_id INT, firm_id INT, active INT) USING parquet

DROP TABLE IF EXISTS org.staff

CREATE TABLE org.staff (id INT, name STRING, manager_id INT, active INT) USING parquet
