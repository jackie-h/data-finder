# Org Chart Mapping

## Model: ../models/orgchart.md

## DataStore: orgchart_db (Database)

| Scheme          | processing_start | processing_end | business_date | business_date_from | business_date_to |
|-----------------|------------------|----------------|---------------|--------------------|------------------|
| processing_only | in_z             | out_z          |               |                    |                  |

### Schema: hr

#### Table: employees → Employee

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|----------|
| id         | INT     | PK  | N        | id       |
| name       | VARCHAR |     | Y        | name     |
| start_date | DATE    |     | Y        | startDate |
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

#### Table: levels → Level (milestoning: processing_only)

| Column      | Type      | Key | Nullable | Property ID |
|-------------|-----------|-----|----------|-------------|
| id          | INT       | PK  | N        | id          |
| employee_id | INT       | FK  | N        | employee    |
| level       | INT       |     | N        | level       |
| band        | INT       |     | Y        | band        |
| in_z        | TIMESTAMP |     | Y        | validFrom   |
| out_z       | TIMESTAMP |     | Y        | validTo     |

#### Association: EmployeeLevel

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| employee_id   | employees    | id            |

#### Table: salaries → Salary (milestoning: processing_only)

| Column      | Type          | Key | Nullable | Property ID |
|-------------|---------------|-----|----------|-------------|
| id          | INT           | PK  | N        | id          |
| employee_id | INT           | FK  | N        | employee    |
| salary      | DECIMAL(10,2) |     | N        | salary      |
| budget      | DECIMAL(10,2) |     | Y        | budget      |
| in_z        | TIMESTAMP     |     | Y        | validFrom   |
| out_z       | TIMESTAMP     |     | Y        | validTo     |

#### Association: EmployeeSalary

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| employee_id   | employees    | id            |

#### Table: reviews → Review (milestoning: processing_only)

| Column        | Type      | Key | Nullable | Property ID  |
|---------------|-----------|-----|----------|--------------|
| id            | INT       | PK  | N        | id           |
| employee_id   | INT       | FK  | N        | employee     |
| due_date      | DATE      |     | N        | dueDate      |
| reviewed_on   | DATE      |     | Y        | reviewedOn   |
| rating        | DOUBLE    |     | N        | rating       |
| target_rating | DOUBLE    |     | Y        | targetRating |
| approved      | BOOLEAN   |     | Y        | approved     |
| signed_off    | BOOLEAN   |     | Y        | signedOff    |
| in_z          | TIMESTAMP |     | Y        | validFrom    |
| out_z         | TIMESTAMP |     | Y        | validTo      |

#### Association: EmployeeReview

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| employee_id   | employees    | id            |
