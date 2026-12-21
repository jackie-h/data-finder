DROP SCHEMA IF EXISTS "tpch" CASCADE

CREATE SCHEMA "tpch"

CREATE TABLE "tpch"."region" ("r_regionkey" INT, "r_name" VARCHAR, "r_comment" VARCHAR)

CREATE TABLE "tpch"."nation" ("n_nationkey" INT, "n_name" VARCHAR, "n_regionkey" INT, "n_comment" VARCHAR)

CREATE TABLE "tpch"."supplier" ("s_suppkey" INT, "s_name" VARCHAR, "s_address" VARCHAR, "s_nationkey" INT, "s_phone" VARCHAR, "s_acctbal" DOUBLE PRECISION, "s_comment" VARCHAR, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

CREATE TABLE "tpch"."part" ("p_partkey" INT, "p_name" VARCHAR, "p_mfgr" VARCHAR, "p_brand" VARCHAR, "p_type" VARCHAR, "p_size" INT, "p_container" VARCHAR, "p_retailprice" DOUBLE PRECISION, "p_comment" VARCHAR, "availability_time_begin" DATE, "availability_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

CREATE TABLE "tpch"."partsupp" ("ps_partkey" INT, "ps_suppkey" INT, "ps_availqty" INT, "ps_supplycost" DOUBLE PRECISION, "ps_comment" VARCHAR, "validity_time_begin" DATE, "validity_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

CREATE TABLE "tpch"."customer" ("c_custkey" INT, "c_name" VARCHAR, "c_address" VARCHAR, "c_nationkey" INT, "c_phone" VARCHAR, "c_acctbal" DOUBLE PRECISION, "c_mktsegment" VARCHAR, "c_comment" VARCHAR, "visible_time_begin" DATE, "visible_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

CREATE TABLE "tpch"."orders" ("o_orderkey" INT, "o_custkey" INT, "o_orderstatus" VARCHAR, "o_totalprice" DOUBLE PRECISION, "o_orderdate" DATE, "o_orderpriority" VARCHAR, "o_clerk" VARCHAR, "o_shippriority" INT, "o_comment" VARCHAR, "receivable_time_begin" DATE, "receivable_time_end" DATE, "active_time_begin" DATE, "active_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

CREATE TABLE "tpch"."lineitem" ("l_orderkey" INT, "l_linenumber" INT, "l_partkey" INT, "l_suppkey" INT, "l_quantity" DOUBLE PRECISION, "l_extendedprice" DOUBLE PRECISION, "l_discount" DOUBLE PRECISION, "l_tax" DOUBLE PRECISION, "l_returnflag" VARCHAR, "l_linestatus" VARCHAR, "l_shipdate" DATE, "l_commitdate" DATE, "l_receiptdate" DATE, "l_shipinstruct" VARCHAR, "l_shipmode" VARCHAR, "l_comment" VARCHAR, "active_time_begin" DATE, "active_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)
