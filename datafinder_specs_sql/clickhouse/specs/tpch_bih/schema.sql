SET session_timezone = 'UTC'

DROP DATABASE IF EXISTS "tpch"

CREATE DATABASE "tpch"

CREATE TABLE "tpch"."region" ("r_regionkey" Nullable(Int32), "r_name" Nullable(String), "r_comment" Nullable(String)) ENGINE = Memory

CREATE TABLE "tpch"."nation" ("n_nationkey" Nullable(Int32), "n_name" Nullable(String), "n_regionkey" Nullable(Int32), "n_comment" Nullable(String)) ENGINE = Memory

CREATE TABLE "tpch"."supplier" ("s_suppkey" Nullable(Int32), "s_name" Nullable(String), "s_address" Nullable(String), "s_nationkey" Nullable(Int32), "s_phone" Nullable(String), "s_acctbal" Nullable(Float64), "s_comment" Nullable(String), "sys_time_begin" Nullable(DateTime64(6)), "sys_time_end" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "tpch"."part" ("p_partkey" Nullable(Int32), "p_name" Nullable(String), "p_mfgr" Nullable(String), "p_brand" Nullable(String), "p_type" Nullable(String), "p_size" Nullable(Int32), "p_container" Nullable(String), "p_retailprice" Nullable(Float64), "p_comment" Nullable(String), "availability_time_begin" Nullable(Date32), "availability_time_end" Nullable(Date32), "sys_time_begin" Nullable(DateTime64(6)), "sys_time_end" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "tpch"."partsupp" ("ps_partkey" Nullable(Int32), "ps_suppkey" Nullable(Int32), "ps_availqty" Nullable(Int32), "ps_supplycost" Nullable(Float64), "ps_comment" Nullable(String), "validity_time_begin" Nullable(Date32), "validity_time_end" Nullable(Date32), "sys_time_begin" Nullable(DateTime64(6)), "sys_time_end" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "tpch"."customer" ("c_custkey" Nullable(Int32), "c_name" Nullable(String), "c_address" Nullable(String), "c_nationkey" Nullable(Int32), "c_phone" Nullable(String), "c_acctbal" Nullable(Float64), "c_mktsegment" Nullable(String), "c_comment" Nullable(String), "visible_time_begin" Nullable(Date32), "visible_time_end" Nullable(Date32), "sys_time_begin" Nullable(DateTime64(6)), "sys_time_end" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "tpch"."orders" ("o_orderkey" Nullable(Int32), "o_custkey" Nullable(Int32), "o_orderstatus" Nullable(String), "o_totalprice" Nullable(Float64), "o_orderdate" Nullable(Date32), "o_orderpriority" Nullable(String), "o_clerk" Nullable(String), "o_shippriority" Nullable(Int32), "o_comment" Nullable(String), "receivable_time_begin" Nullable(Date32), "receivable_time_end" Nullable(Date32), "active_time_begin" Nullable(Date32), "active_time_end" Nullable(Date32), "sys_time_begin" Nullable(DateTime64(6)), "sys_time_end" Nullable(DateTime64(6))) ENGINE = Memory

CREATE TABLE "tpch"."lineitem" ("l_orderkey" Nullable(Int32), "l_linenumber" Nullable(Int32), "l_partkey" Nullable(Int32), "l_suppkey" Nullable(Int32), "l_quantity" Nullable(Float64), "l_extendedprice" Nullable(Float64), "l_discount" Nullable(Float64), "l_tax" Nullable(Float64), "l_returnflag" Nullable(String), "l_linestatus" Nullable(String), "l_shipdate" Nullable(Date32), "l_commitdate" Nullable(Date32), "l_receiptdate" Nullable(Date32), "l_shipinstruct" Nullable(String), "l_shipmode" Nullable(String), "l_comment" Nullable(String), "active_time_begin" Nullable(Date32), "active_time_end" Nullable(Date32), "sys_time_begin" Nullable(DateTime64(6)), "sys_time_end" Nullable(DateTime64(6))) ENGINE = Memory
