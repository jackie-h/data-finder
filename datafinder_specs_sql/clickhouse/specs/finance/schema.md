# Tables of finance

## DataStore: db (Database)

### Schema: ref_data

#### Table: account_master → ?

| Column    | Type      | Key | Nullable | Property ID |
| --------- | --------- | --- | -------- | ----------- |
| ID        | INT       |     | Y        |             |
| ACCT_NAME | VARCHAR   |     | Y        |             |
| BRANCH_ID | INT       |     | Y        |             |
| DESK_ID   | INT       |     | Y        |             |
| in_z      | TIMESTAMP |     | Y        |             |
| out_z     | TIMESTAMP |     | Y        |             |

#### Table: branch → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| ID     | INT     |     | N        |             |
| CITY   | VARCHAR |     | Y        |             |

#### Table: desk → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| ID     | INT     |     | N        |             |
| NAME   | VARCHAR |     | N        |             |

#### Table: price → ?

| Column | Type      | Key | Nullable | Property ID |
| ------ | --------- | --- | -------- | ----------- |
| SYM    | VARCHAR   |     | Y        |             |
| PRICE  | DOUBLE    |     | Y        |             |
| in_z   | TIMESTAMP |     | Y        |             |
| out_z  | TIMESTAMP |     | Y        |             |

### Schema: trading

#### Table: contractualposition → ?

| Column     | Type      | Key | Nullable | Property ID |
| ---------- | --------- | --- | -------- | ----------- |
| DATE       | DATE      |     | Y        |             |
| QUANTITY   | DOUBLE    |     | Y        |             |
| NPV        | DOUBLE    |     | Y        |             |
| ACCOUNT_ID | INT       |     | Y        |             |
| in_z       | TIMESTAMP |     | Y        |             |
| out_z      | TIMESTAMP |     | Y        |             |

#### Table: financialmeasure → ?

| Column        | Type          | Key | Nullable | Property ID |
| ------------- | ------------- | --- | -------- | ----------- |
| DATE          | DATE          |     | Y        |             |
| ACCOUNT_ID    | INT           |     | Y        |             |
| MEASURE_TYPE  | VARCHAR       |     | Y        |             |
| MEASURE_VALUE | DECIMAL(18,2) |     | Y        |             |
| in_z          | TIMESTAMP     |     | Y        |             |
| out_z         | TIMESTAMP     |     | Y        |             |

#### Table: trades → ?

| Column     | Type      | Key | Nullable | Property ID |
| ---------- | --------- | --- | -------- | ----------- |
| sym        | VARCHAR   |     | Y        |             |
| price      | DOUBLE    |     | Y        |             |
| is_settled | BOOLEAN   |     | Y        |             |
| account_id | INT       |     | Y        |             |
| in_z       | TIMESTAMP |     | Y        |             |
| out_z      | TIMESTAMP |     | Y        |             |

