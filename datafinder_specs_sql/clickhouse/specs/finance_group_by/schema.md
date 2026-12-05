# Tables of finance_group_by

## DataStore: db (Database)

### Schema: ref_data

#### Table: account_master → ?

| Column    | Type      | Key | Nullable | Property ID |
| --------- | --------- | --- | -------- | ----------- |
| ID        | INT       |     | Y        |             |
| ACCT_NAME | VARCHAR   |     | Y        |             |
| BRANCH_ID | INT       |     | Y        |             |
| in_z      | TIMESTAMP |     | Y        |             |
| out_z     | TIMESTAMP |     | Y        |             |

#### Table: branch → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| ID     | INT     |     | Y        |             |
| CITY   | VARCHAR |     | Y        |             |

#### Table: price → ?

| Column | Type      | Key | Nullable | Property ID |
| ------ | --------- | --- | -------- | ----------- |
| SYM    | VARCHAR   |     | Y        |             |
| PRICE  | DOUBLE    |     | Y        |             |
| in_z   | TIMESTAMP |     | Y        |             |
| out_z  | TIMESTAMP |     | Y        |             |

### Schema: trading

#### Table: trades → ?

| Column     | Type      | Key | Nullable | Property ID |
| ---------- | --------- | --- | -------- | ----------- |
| sym        | VARCHAR   |     | Y        |             |
| price      | DOUBLE    |     | Y        |             |
| is_settled | BOOLEAN   |     | Y        |             |
| account_id | INT       |     | Y        |             |
| in_z       | TIMESTAMP |     | Y        |             |
| out_z      | TIMESTAMP |     | Y        |             |

