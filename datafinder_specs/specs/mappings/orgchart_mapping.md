# Org Chart Mapping

## Model: ../models/orgchart.md

## DataStore: orgchart_db (Database)

### Schema: hr

#### Table: employees → Employee

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|----------|
| id         | INT     | PK  | N        | id       |
| name       | VARCHAR |     | Y        | name     |
| start_date | DATE    |     | Y        | startDate |
| manager_id | INT     | FK  | Y        | manager  |
| last_login | TIMESTAMP |   | Y        | lastLogin |

#### Association: EmployeeManager

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| manager_id    | employees    | id            |
