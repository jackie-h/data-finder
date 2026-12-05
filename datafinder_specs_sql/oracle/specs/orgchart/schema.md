# Tables of orgchart

## DataStore: db (Database)

### Schema: hr

#### Table: employees → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | BIGINT  | PK  | N        |             |
| name       | VARCHAR |     | N        |             |
| manager_id | BIGINT  |     | Y        |             |
| start_date | DATE    |     | Y        |             |

