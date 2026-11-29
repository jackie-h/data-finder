BEGIN EXECUTE IMMEDIATE 'DROP USER "tpch" CASCADE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -1918 THEN RAISE; END IF; END;

CREATE USER "tpch" IDENTIFIED BY "unused_Password1" QUOTA UNLIMITED ON USERS

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."region" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."region" ("r_regionkey" NUMBER(10), "r_name" VARCHAR2(4000), "r_comment" VARCHAR2(4000))

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."nation" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."nation" ("n_nationkey" NUMBER(10), "n_name" VARCHAR2(4000), "n_regionkey" NUMBER(10), "n_comment" VARCHAR2(4000))

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."supplier" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."supplier" ("s_suppkey" NUMBER(10), "s_name" VARCHAR2(4000), "s_address" VARCHAR2(4000), "s_nationkey" NUMBER(10), "s_phone" VARCHAR2(4000), "s_acctbal" BINARY_DOUBLE, "s_comment" VARCHAR2(4000), "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."part" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."part" ("p_partkey" NUMBER(10), "p_name" VARCHAR2(4000), "p_mfgr" VARCHAR2(4000), "p_brand" VARCHAR2(4000), "p_type" VARCHAR2(4000), "p_size" NUMBER(10), "p_container" VARCHAR2(4000), "p_retailprice" BINARY_DOUBLE, "p_comment" VARCHAR2(4000), "availability_time_begin" DATE, "availability_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."partsupp" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."partsupp" ("ps_partkey" NUMBER(10), "ps_suppkey" NUMBER(10), "ps_availqty" NUMBER(10), "ps_supplycost" BINARY_DOUBLE, "ps_comment" VARCHAR2(4000), "validity_time_begin" DATE, "validity_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."customer" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."customer" ("c_custkey" NUMBER(10), "c_name" VARCHAR2(4000), "c_address" VARCHAR2(4000), "c_nationkey" NUMBER(10), "c_phone" VARCHAR2(4000), "c_acctbal" BINARY_DOUBLE, "c_mktsegment" VARCHAR2(4000), "c_comment" VARCHAR2(4000), "visible_time_begin" DATE, "visible_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."orders" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."orders" ("o_orderkey" NUMBER(10), "o_custkey" NUMBER(10), "o_orderstatus" VARCHAR2(4000), "o_totalprice" BINARY_DOUBLE, "o_orderdate" DATE, "o_orderpriority" VARCHAR2(4000), "o_clerk" VARCHAR2(4000), "o_shippriority" NUMBER(10), "o_comment" VARCHAR2(4000), "receivable_time_begin" DATE, "receivable_time_end" DATE, "active_time_begin" DATE, "active_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)

BEGIN EXECUTE IMMEDIATE 'DROP TABLE "tpch"."lineitem" PURGE'; EXCEPTION WHEN OTHERS THEN IF SQLCODE != -942 THEN RAISE; END IF; END;

CREATE TABLE "tpch"."lineitem" ("l_orderkey" NUMBER(10), "l_linenumber" NUMBER(10), "l_partkey" NUMBER(10), "l_suppkey" NUMBER(10), "l_quantity" BINARY_DOUBLE, "l_extendedprice" BINARY_DOUBLE, "l_discount" BINARY_DOUBLE, "l_tax" BINARY_DOUBLE, "l_returnflag" VARCHAR2(4000), "l_linestatus" VARCHAR2(4000), "l_shipdate" DATE, "l_commitdate" DATE, "l_receiptdate" DATE, "l_shipinstruct" VARCHAR2(4000), "l_shipmode" VARCHAR2(4000), "l_comment" VARCHAR2(4000), "active_time_begin" DATE, "active_time_end" DATE, "sys_time_begin" TIMESTAMP, "sys_time_end" TIMESTAMP)
