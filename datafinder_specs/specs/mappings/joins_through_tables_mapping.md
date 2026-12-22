# Joins Through Tables Mapping

An Association table with more than one row is a path through the tables it names, each row starting from a column of the table the row
before it reached, and the tables on the way have no class. An Association for a property of an embedded object says where it is embedded.

- An employee's home address is held in the employee's row: its street is the `street` column, and its country is reached from the
  `postcode` column through `postcode_areas`, a table that gives the country of each postcode.
- An employee's projects are reached through `assignments`, a table that links employees to projects (many to many).
- An employee's citizenships are rows of a table of their own, `citizenships`, whose class `Citizenship` is milestoned by the range
  `valid_from` to `valid_to`: a date given to `citizenships` selects the ones held on it. Its country is one join on.
- An employee's site is three tables on: the employee's department, the cost centre of the department, and the site of the cost centre.

## Model: ../models/joins_through_tables_model.md

## DataStore: hr_db (Database)

| Scheme              | processing_start | processing_end | business_date | business_date_from | business_date_to | infinite_datetime |
|---------------------|------------------|----------------|---------------|--------------------|------------------|-------------------|
| business_date_range |                  |                |               | valid_from         | valid_to         | 9999-12-31        |

### Schema: hr

#### Table: employees → Employee

| Column          | Type    | Key | Nullable | Property ID  |
|-----------------|---------|-----|----------|--------------|
| id              | INT     | PK  | N        | id           |
| name            | VARCHAR |     | Y        | name         |
| street          | VARCHAR |     | Y        | home.street  |
| postcode        | VARCHAR | FK  | Y        | home.country |
| department_code | VARCHAR | FK  | Y        | site         |

#### Table: postcode_areas

| Column       | Type    | Key | Nullable | Property ID |
|--------------|---------|-----|----------|-------------|
| postcode     | VARCHAR | PK  | N        |             |
| country_code | VARCHAR |     | Y        |             |

#### Table: countries → Country

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| code   | VARCHAR | PK  | N        | code        |
| name   | VARCHAR |     | Y        | name        |

#### Association: AddressCountry (embedded in Employee.home)

| Source Column | Target Table   | Target Column |
|---------------|----------------|---------------|
| postcode      | postcode_areas | postcode      |
| country_code  | countries      | code          |

#### Table: assignments

| Column      | Type | Key | Nullable | Property ID |
|-------------|------|-----|----------|-------------|
| employee_id | INT  | FK  | N        |             |
| project_id  | INT  | FK  | N        |             |

#### Table: projects → Project

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | name        |

#### Association: EmployeeProjects

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| id            | assignments  | employee_id   |
| project_id    | projects     | id            |

#### Table: departments

| Column            | Type    | Key | Nullable | Property ID |
|-------------------|---------|-----|----------|-------------|
| code              | VARCHAR | PK  | N        |             |
| cost_centre_code  | VARCHAR | FK  | Y        |             |

#### Table: cost_centres

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| code      | VARCHAR | PK  | N        |             |
| site_code | VARCHAR | FK  | Y        |             |

#### Table: sites → Site

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| code   | VARCHAR | PK  | N        | code        |
| name   | VARCHAR |     | Y        | name        |

#### Association: EmployeeSite

| Source Column    | Target Table | Target Column |
|------------------|--------------|---------------|
| department_code  | departments  | code          |
| cost_centre_code | cost_centres | code          |
| site_code        | sites        | code          |

#### Table: citizenships → Citizenship (milestoning: business_date_range)

| Column       | Type    | Key | Nullable | Property ID  |
|--------------|---------|-----|----------|--------------|
| id           | INT     | PK  | N        | id           |
| employee_id  | INT     | FK  | N        | employee     |
| country_code | VARCHAR | FK  | N        | country      |
| valid_from   | DATE    |     | Y        | businessFrom |
| valid_to     | DATE    |     | Y        | businessThru |

#### Association: EmployeeCitizenships

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| employee_id   | employees    | id            |

#### Association: CitizenshipCountry

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| country_code  | countries    | code          |
