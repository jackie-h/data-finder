# Tables of join_conditions

## DataStore: db (Database)

### Schema: org

#### Table: firms → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | INT     |     | Y        |             |
| legal_name | VARCHAR |     | Y        |             |
| flag       | INT     |     | Y        |             |

#### Table: memberships → ?

| Column    | Type | Key | Nullable | Property ID |
| --------- | ---- | --- | -------- | ----------- |
| person_id | INT  |     | Y        |             |
| firm_id   | INT  |     | Y        |             |
| active    | INT  |     | Y        |             |

#### Table: persons → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | INT     |     | Y        |             |
| first_name | VARCHAR |     | Y        |             |
| flag       | INT     |     | Y        |             |
| firm_id    | INT     |     | Y        |             |

#### Table: staff → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | INT     |     | Y        |             |
| name       | VARCHAR |     | Y        |             |
| manager_id | INT     |     | Y        |             |
| active     | INT     |     | Y        |             |

