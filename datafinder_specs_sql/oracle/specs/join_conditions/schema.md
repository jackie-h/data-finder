# Tables of join_conditions

## DataStore: db (Database)

### Schema: org

#### Table: firms → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | BIGINT  |     | Y        |             |
| legal_name | VARCHAR |     | Y        |             |
| flag       | BIGINT  |     | Y        |             |

#### Table: memberships → ?

| Column    | Type   | Key | Nullable | Property ID |
| --------- | ------ | --- | -------- | ----------- |
| person_id | BIGINT |     | Y        |             |
| firm_id   | BIGINT |     | Y        |             |
| active    | BIGINT |     | Y        |             |

#### Table: persons → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | BIGINT  |     | Y        |             |
| first_name | VARCHAR |     | Y        |             |
| flag       | BIGINT  |     | Y        |             |
| firm_id    | BIGINT  |     | Y        |             |

#### Table: staff → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | BIGINT  |     | Y        |             |
| name       | VARCHAR |     | Y        |             |
| manager_id | BIGINT  |     | Y        |             |
| active     | BIGINT  |     | Y        |             |

