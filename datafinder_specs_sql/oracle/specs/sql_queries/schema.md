# Tables of sql_queries

## DataStore: db (Database)

### Schema: org

#### Table: firms → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | BIGINT  |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

#### Table: holders → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| id        | BIGINT  |     | Y        |             |
| rate_code | VARCHAR |     | Y        |             |

#### Table: people → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| person_id  | BIGINT  |     | Y        |             |
| first_name | VARCHAR |     | Y        |             |
| age        | BIGINT  |     | Y        |             |
| firm_id    | BIGINT  |     | Y        |             |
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
| acc_num | BIGINT  |     | Y        |             |
| gsn     | VARCHAR |     | Y        |             |
| qty     | BIGINT  |     | Y        |             |

#### Table: units → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| unit_id   | BIGINT  |     | Y        |             |
| name      | VARCHAR |     | Y        |             |
| parent_id | BIGINT  |     | Y        |             |
| active    | BIGINT  |     | Y        |             |

