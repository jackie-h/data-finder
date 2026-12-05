# Tables of embedded

## DataStore: db (Database)

### Schema: ref_data

#### Table: account_master → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| ID        | INT     |     | Y        |             |
| ACCT_NAME | VARCHAR |     | Y        |             |
| BRANCH_ID | INT     |     | Y        |             |

#### Table: branch_master → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| ID     | INT     |     | Y        |             |
| CITY   | VARCHAR |     | Y        |             |

### Schema: trading

#### Table: trades → ?

| Column      | Type      | Key | Nullable | Property ID |
| ----------- | --------- | --- | -------- | ----------- |
| sym         | VARCHAR   |     | Y        |             |
| price       | DOUBLE    |     | Y        |             |
| is_settled  | BOOLEAN   |     | Y        |             |
| account_id  | INT       |     | Y        |             |
| in_z        | TIMESTAMP |     | Y        |             |
| out_z       | TIMESTAMP |     | Y        |             |
| acct_name   | VARCHAR   |     | Y        |             |
| branch_city | VARCHAR   |     | Y        |             |

