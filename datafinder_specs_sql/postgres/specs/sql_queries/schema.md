# Tables of sql_queries

## DataStore: db (Database)

### Schema: org

#### Table: firms → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | INT     |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

#### Table: holders → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| id        | INT     |     | Y        |             |
| rate_code | VARCHAR |     | Y        |             |

#### Table: people → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| person_id  | INT     |     | Y        |             |
| first_name | VARCHAR |     | Y        |             |
| age        | INT     |     | Y        |             |
| firm_id    | INT     |     | Y        |             |
| firm_name  | VARCHAR |     | Y        |             |

#### Table: quotes → ?

| Column | Type      | Key | Nullable | Property ID |
| ------ | --------- | --- | -------- | ----------- |
| code   | VARCHAR   |     | Y        |             |
| amount | DOUBLE    |     | Y        |             |
| in_z   | TIMESTAMP |     | Y        |             |
| out_z  | TIMESTAMP |     | Y        |             |
| from_z | DATE      |     | Y        |             |
| thru_z | DATE      |     | Y        |             |

#### Table: rates → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| code   | VARCHAR |     | Y        |             |
| amount | DOUBLE  |     | Y        |             |
| from_z | DATE    |     | Y        |             |
| thru_z | DATE    |     | Y        |             |

#### Table: trades → ?

| Column  | Type    | Key | Nullable | Property ID |
| ------- | ------- | --- | -------- | ----------- |
| acc_num | INT     |     | Y        |             |
| gsn     | VARCHAR |     | Y        |             |
| qty     | INT     |     | Y        |             |

#### Table: units → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| unit_id   | INT     |     | Y        |             |
| name      | VARCHAR |     | Y        |             |
| parent_id | INT     |     | Y        |             |
| active    | INT     |     | Y        |             |

