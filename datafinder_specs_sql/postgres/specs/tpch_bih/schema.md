# Tables of tpch_bih

## DataStore: db (Database)

### Schema: tpch

#### Table: customer → ?

| Column             | Type      | Key | Nullable | Property ID |
| ------------------ | --------- | --- | -------- | ----------- |
| c_custkey          | INT       |     | Y        |             |
| c_name             | VARCHAR   |     | Y        |             |
| c_address          | VARCHAR   |     | Y        |             |
| c_nationkey        | INT       |     | Y        |             |
| c_phone            | VARCHAR   |     | Y        |             |
| c_acctbal          | DOUBLE    |     | Y        |             |
| c_mktsegment       | VARCHAR   |     | Y        |             |
| c_comment          | VARCHAR   |     | Y        |             |
| visible_time_begin | DATE      |     | Y        |             |
| visible_time_end   | DATE      |     | Y        |             |
| sys_time_begin     | TIMESTAMP |     | Y        |             |
| sys_time_end       | TIMESTAMP |     | Y        |             |

#### Table: lineitem → ?

| Column            | Type      | Key | Nullable | Property ID |
| ----------------- | --------- | --- | -------- | ----------- |
| l_orderkey        | INT       |     | Y        |             |
| l_linenumber      | INT       |     | Y        |             |
| l_partkey         | INT       |     | Y        |             |
| l_suppkey         | INT       |     | Y        |             |
| l_quantity        | DOUBLE    |     | Y        |             |
| l_extendedprice   | DOUBLE    |     | Y        |             |
| l_discount        | DOUBLE    |     | Y        |             |
| l_tax             | DOUBLE    |     | Y        |             |
| l_returnflag      | VARCHAR   |     | Y        |             |
| l_linestatus      | VARCHAR   |     | Y        |             |
| l_shipdate        | DATE      |     | Y        |             |
| l_commitdate      | DATE      |     | Y        |             |
| l_receiptdate     | DATE      |     | Y        |             |
| l_shipinstruct    | VARCHAR   |     | Y        |             |
| l_shipmode        | VARCHAR   |     | Y        |             |
| l_comment         | VARCHAR   |     | Y        |             |
| active_time_begin | DATE      |     | Y        |             |
| active_time_end   | DATE      |     | Y        |             |
| sys_time_begin    | TIMESTAMP |     | Y        |             |
| sys_time_end      | TIMESTAMP |     | Y        |             |

#### Table: nation → ?

| Column      | Type    | Key | Nullable | Property ID |
| ----------- | ------- | --- | -------- | ----------- |
| n_nationkey | INT     |     | Y        |             |
| n_name      | VARCHAR |     | Y        |             |
| n_regionkey | INT     |     | Y        |             |
| n_comment   | VARCHAR |     | Y        |             |

#### Table: orders → ?

| Column                | Type      | Key | Nullable | Property ID |
| --------------------- | --------- | --- | -------- | ----------- |
| o_orderkey            | INT       |     | Y        |             |
| o_custkey             | INT       |     | Y        |             |
| o_orderstatus         | VARCHAR   |     | Y        |             |
| o_totalprice          | DOUBLE    |     | Y        |             |
| o_orderdate           | DATE      |     | Y        |             |
| o_orderpriority       | VARCHAR   |     | Y        |             |
| o_clerk               | VARCHAR   |     | Y        |             |
| o_shippriority        | INT       |     | Y        |             |
| o_comment             | VARCHAR   |     | Y        |             |
| receivable_time_begin | DATE      |     | Y        |             |
| receivable_time_end   | DATE      |     | Y        |             |
| active_time_begin     | DATE      |     | Y        |             |
| active_time_end       | DATE      |     | Y        |             |
| sys_time_begin        | TIMESTAMP |     | Y        |             |
| sys_time_end          | TIMESTAMP |     | Y        |             |

#### Table: part → ?

| Column                  | Type      | Key | Nullable | Property ID |
| ----------------------- | --------- | --- | -------- | ----------- |
| p_partkey               | INT       |     | Y        |             |
| p_name                  | VARCHAR   |     | Y        |             |
| p_mfgr                  | VARCHAR   |     | Y        |             |
| p_brand                 | VARCHAR   |     | Y        |             |
| p_type                  | VARCHAR   |     | Y        |             |
| p_size                  | INT       |     | Y        |             |
| p_container             | VARCHAR   |     | Y        |             |
| p_retailprice           | DOUBLE    |     | Y        |             |
| p_comment               | VARCHAR   |     | Y        |             |
| availability_time_begin | DATE      |     | Y        |             |
| availability_time_end   | DATE      |     | Y        |             |
| sys_time_begin          | TIMESTAMP |     | Y        |             |
| sys_time_end            | TIMESTAMP |     | Y        |             |

#### Table: partsupp → ?

| Column              | Type      | Key | Nullable | Property ID |
| ------------------- | --------- | --- | -------- | ----------- |
| ps_partkey          | INT       |     | Y        |             |
| ps_suppkey          | INT       |     | Y        |             |
| ps_availqty         | INT       |     | Y        |             |
| ps_supplycost       | DOUBLE    |     | Y        |             |
| ps_comment          | VARCHAR   |     | Y        |             |
| validity_time_begin | DATE      |     | Y        |             |
| validity_time_end   | DATE      |     | Y        |             |
| sys_time_begin      | TIMESTAMP |     | Y        |             |
| sys_time_end        | TIMESTAMP |     | Y        |             |

#### Table: region → ?

| Column      | Type    | Key | Nullable | Property ID |
| ----------- | ------- | --- | -------- | ----------- |
| r_regionkey | INT     |     | Y        |             |
| r_name      | VARCHAR |     | Y        |             |
| r_comment   | VARCHAR |     | Y        |             |

#### Table: supplier → ?

| Column         | Type      | Key | Nullable | Property ID |
| -------------- | --------- | --- | -------- | ----------- |
| s_suppkey      | INT       |     | Y        |             |
| s_name         | VARCHAR   |     | Y        |             |
| s_address      | VARCHAR   |     | Y        |             |
| s_nationkey    | INT       |     | Y        |             |
| s_phone        | VARCHAR   |     | Y        |             |
| s_acctbal      | DOUBLE    |     | Y        |             |
| s_comment      | VARCHAR   |     | Y        |             |
| sys_time_begin | TIMESTAMP |     | Y        |             |
| sys_time_end   | TIMESTAMP |     | Y        |             |

