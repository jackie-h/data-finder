CREATE DATABASE IF NOT EXISTS tpch

DROP TABLE IF EXISTS tpch.region

CREATE TABLE tpch.region (r_regionkey INT, r_name STRING, r_comment STRING) USING parquet

DROP TABLE IF EXISTS tpch.nation

CREATE TABLE tpch.nation (n_nationkey INT, n_name STRING, n_regionkey INT, n_comment STRING) USING parquet

DROP TABLE IF EXISTS tpch.supplier

CREATE TABLE tpch.supplier (s_suppkey INT, s_name STRING, s_address STRING, s_nationkey INT, s_phone STRING, s_acctbal DOUBLE, s_comment STRING, sys_time_begin TIMESTAMP_NTZ, sys_time_end TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS tpch.part

CREATE TABLE tpch.part (p_partkey INT, p_name STRING, p_mfgr STRING, p_brand STRING, p_type STRING, p_size INT, p_container STRING, p_retailprice DOUBLE, p_comment STRING, availability_time_begin DATE, availability_time_end DATE, sys_time_begin TIMESTAMP_NTZ, sys_time_end TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS tpch.partsupp

CREATE TABLE tpch.partsupp (ps_partkey INT, ps_suppkey INT, ps_availqty INT, ps_supplycost DOUBLE, ps_comment STRING, validity_time_begin DATE, validity_time_end DATE, sys_time_begin TIMESTAMP_NTZ, sys_time_end TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS tpch.customer

CREATE TABLE tpch.customer (c_custkey INT, c_name STRING, c_address STRING, c_nationkey INT, c_phone STRING, c_acctbal DOUBLE, c_mktsegment STRING, c_comment STRING, visible_time_begin DATE, visible_time_end DATE, sys_time_begin TIMESTAMP_NTZ, sys_time_end TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS tpch.orders

CREATE TABLE tpch.orders (o_orderkey INT, o_custkey INT, o_orderstatus STRING, o_totalprice DOUBLE, o_orderdate DATE, o_orderpriority STRING, o_clerk STRING, o_shippriority INT, o_comment STRING, receivable_time_begin DATE, receivable_time_end DATE, active_time_begin DATE, active_time_end DATE, sys_time_begin TIMESTAMP_NTZ, sys_time_end TIMESTAMP_NTZ) USING parquet

DROP TABLE IF EXISTS tpch.lineitem

CREATE TABLE tpch.lineitem (l_orderkey INT, l_linenumber INT, l_partkey INT, l_suppkey INT, l_quantity DOUBLE, l_extendedprice DOUBLE, l_discount DOUBLE, l_tax DOUBLE, l_returnflag STRING, l_linestatus STRING, l_shipdate DATE, l_commitdate DATE, l_receiptdate DATE, l_shipinstruct STRING, l_shipmode STRING, l_comment STRING, active_time_begin DATE, active_time_end DATE, sys_time_begin TIMESTAMP_NTZ, sys_time_end TIMESTAMP_NTZ) USING parquet
