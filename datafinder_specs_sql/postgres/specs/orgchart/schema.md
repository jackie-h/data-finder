# Tables of orgchart

## DataStore: db (Database)

### Schema: hr

#### Table: employees → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| id         | INT     | PK  | N        |             |
| name       | VARCHAR |     | N        |             |
| manager_id | INT     |     | Y        |             |
| start_date | DATE    |     | Y        |             |

