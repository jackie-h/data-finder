# Citizenships Mapping

An employee holds a citizenship for a range of dates, in a table of its own: `citizenships` has the employee, the country, and the
range the citizenship is held for, so the class `Citizenship` is milestoned and a date given to `citizenships` selects the ones held on it.

## Model: ../models/citizenships_model.md

## DataStore: hr_db (Database)

| Scheme              | processing_start | processing_end | business_date | business_date_from | business_date_to | infinite_datetime |
|---------------------|------------------|----------------|---------------|--------------------|------------------|-------------------|
| business_date_range |                  |                |               | valid_from         | valid_to         | 9999-12-31        |

### Schema: hr

#### Table: employees → Employee

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| id     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | name        |

#### Table: citizenships → Citizenship (milestoning: business_date_range)

| Column       | Type    | Key | Nullable | Property ID  |
|--------------|---------|-----|----------|--------------|
| id           | INT     | PK  | N        | id           |
| employee_id  | INT     | FK  | N        | employee     |
| country_code | VARCHAR | FK  | N        | country      |
| valid_from   | DATE    |     | Y        | businessFrom |
| valid_to     | DATE    |     | Y        | businessThru |

#### Table: countries → Country

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| code   | VARCHAR | PK  | N        | code        |
| name   | VARCHAR |     | Y        | name        |

#### Association: EmployeeCitizenship

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| employee_id   | employees    | id            |

#### Association: CitizenshipCountry

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| country_code  | countries    | code          |
