# Tables of embedded

## DataStore: db (Database)

### Schema: ref_data

#### Table: account_master → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| ID        | BIGINT  |     | Y        |             |
| ACCT_NAME | VARCHAR |     | Y        |             |
| BRANCH_ID | BIGINT  |     | Y        |             |

#### Table: branch_master → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| ID     | BIGINT  |     | Y        |             |
| CITY   | VARCHAR |     | Y        |             |

### Schema: trading

#### Table: trades → ?

| Column      | Type      | Key | Nullable | Property ID |
| ----------- | --------- | --- | -------- | ----------- |
| sym         | VARCHAR   |     | Y        |             |
| price       | DOUBLE    |     | Y        |             |
| is_settled  | INT       |     | Y        |             |
| account_id  | BIGINT    |     | Y        |             |
| in_z        | TIMESTAMP |     | Y        |             |
| out_z       | TIMESTAMP |     | Y        |             |
| acct_name   | VARCHAR   |     | Y        |             |
| branch_city | VARCHAR   |     | Y        |             |

