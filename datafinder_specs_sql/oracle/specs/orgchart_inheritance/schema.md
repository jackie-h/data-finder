# Tables of orgchart_inheritance

## DataStore: db (Database)

### Schema: hr

#### Table: employees → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| emp_id     | BIGINT  |     | Y        |             |
| first_name | VARCHAR |     | Y        |             |
| last_name  | VARCHAR |     | Y        |             |
| email      | VARCHAR |     | Y        |             |
| department | VARCHAR |     | Y        |             |
| manager_id | BIGINT  |     | Y        |             |

#### Table: projects → ?

| Column      | Type    | Key | Nullable | Property ID |
| ----------- | ------- | --- | -------- | ----------- |
| project_id  | BIGINT  |     | Y        |             |
| name        | VARCHAR |     | Y        |             |
| code        | VARCHAR |     | Y        |             |
| assignee_id | BIGINT  |     | Y        |             |

