# Org Chart Mapping, with no key on the employees table

The same tables as orgchart_mapping.md, but no column of the employees table is its primary key: an aggregate of the reports of an employee is grouped by the plain columns only.

## Model: ../models/orgchart.md

## DataStore: orgchart_db (Database)

### Schema: hr

#### Table: employees → Employee

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|----------|
| id         | INT     |     | N        | id       |
| name       | VARCHAR |     | Y        | name     |
| start_date | DATE    |     | Y        | startDate |
| review_date | DATE   |     | Y        | reviewDate |
| level      | INT     |     | N        | level    |
| band       | INT     |     | Y        | band     |
| rating     | DOUBLE  |     | N        | rating   |
| target_rating | DOUBLE |   | Y        | targetRating |
| salary     | DECIMAL(10,2) | | N      | salary   |
| budget     | DECIMAL(10,2) | | Y      | budget   |
| manager_id | INT     | FK  | Y        | manager  |

#### Association: EmployeeManager

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| manager_id    | employees    | id            |

#### Table: login_events → LoginEvent

| Column       | Type      | Key | Nullable | Property ID |
|--------------|-----------|-----|----------|-------------|
| id           | INT       | PK  | N        | id          |
| employee_id  | INT       | FK  | N        | employee    |
| logged_in_at | TIMESTAMP |     | N        | loggedInAt  |
| logged_out_at | TIMESTAMP |    | Y        | loggedOutAt |

#### Association: EmployeeLogin

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| employee_id   | employees    | id            |
