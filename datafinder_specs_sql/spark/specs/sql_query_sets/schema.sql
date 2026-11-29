CREATE DATABASE IF NOT EXISTS org

DROP TABLE IF EXISTS org.retail_customers

CREATE TABLE org.retail_customers (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS org.corporate_customers

CREATE TABLE org.corporate_customers (id INT, name STRING) USING parquet

DROP TABLE IF EXISTS org.orders

CREATE TABLE org.orders (id INT, customer_id INT, amount INT) USING parquet

DROP TABLE IF EXISTS org.applications_a

CREATE TABLE org.applications_a (id INT, first_name STRING, nick_name STRING, home STRING, firm_name STRING) USING parquet

DROP TABLE IF EXISTS org.applications_b

CREATE TABLE org.applications_b (id INT, given_name STRING, known_as STRING, address STRING) USING parquet
