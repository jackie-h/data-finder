# Tables of sql_query_sets

## DataStore: db (Database)

### Schema: org

#### Table: applications_a → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | BIGINT  |     | Y        |             |
| first_name | VARCHAR |     | Y        |             |
| nick_name  | VARCHAR |     | Y        |             |
| home       | VARCHAR |     | Y        |             |
| firm_name  | VARCHAR |     | Y        |             |

#### Table: applications_b → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | BIGINT  |     | Y        |             |
| given_name | VARCHAR |     | Y        |             |
| known_as   | VARCHAR |     | Y        |             |
| address    | VARCHAR |     | Y        |             |

#### Table: corporate_customers → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | BIGINT  |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

#### Table: orders → ?

| Column      | Type   | Key | Nullable | Property ID |
| ----------- | ------ | --- | -------- | ----------- |
| id          | BIGINT |     | Y        |             |
| customer_id | BIGINT |     | Y        |             |
| amount      | BIGINT |     | Y        |             |

#### Table: retail_customers → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | BIGINT  |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

