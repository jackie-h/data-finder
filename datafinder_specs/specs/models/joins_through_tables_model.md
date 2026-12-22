# Joins Through Tables Model

## Sub-Domain: people.hr

### Class: Employee

| Name     | Description                                                                 |
|----------|-----------------------------------------------------------------------------|
| Employee | A person on the payroll, whose home address is held in the employee's row   |

| Property | Id   | Type    | Multiplicity | Key | Description |
|----------|------|---------|--------------|-----|-------------|
| Id       | id   | Integer | 1            | Y   |             |
| Name     | name | String  | 1            |     |             |

### Class: Address

| Name    | Description          |
|---------|----------------------|
| Address | Where someone lives  |

| Property | Id     | Type   | Multiplicity | Key | Description |
|----------|--------|--------|--------------|-----|-------------|
| Street   | street | String | 1            | Y   |             |

### Class: Country

| Name    | Description |
|---------|-------------|
| Country | A country   |

| Property | Id   | Type   | Multiplicity | Key | Description |
|----------|------|--------|--------------|-----|-------------|
| Code     | code | String | 1            | Y   |             |
| Name     | name | String | 1            |     |             |

### Class: Project

| Name    | Description                |
|---------|----------------------------|
| Project | Work that employees do     |

| Property | Id   | Type    | Multiplicity | Key | Description |
|----------|------|---------|--------------|-----|-------------|
| Id       | id   | Integer | 1            | Y   |             |
| Name     | name | String  | 1            |     |             |

### Class: Site

| Name | Description                       |
|------|-----------------------------------|
| Site | A place that people work from     |

| Property | Id   | Type   | Multiplicity | Key | Description |
|----------|------|--------|--------------|-----|-------------|
| Code     | code | String | 1            | Y   |             |
| Name     | name | String | 1            |     |             |

### Class: Citizenship

| Name        | Description                                                                                                          |
|-------------|----------------------------------------------------------------------------------------------------------------------|
| Citizenship | A country that an employee is a citizen of, for a range of dates; milestoned, as a change of citizenship is a new row |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| Id       | id | Integer | 1            | Y   |             |

### Association: EmployeeHome

| Name         | Source   | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------|----------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| EmployeeHome | Employee | Home                 | home               | 1                   | Address |                      |                    | *                   |             |

### Association: AddressCountry

| Name           | Source  | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                                        |
|----------------|---------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|----------------------------------------------------|
| AddressCountry | Address | Country              | country            | 0..1                | Country |                      |                    | *                   | The country of a postcode, which a table of areas gives |

### Association: EmployeeProjects

| Name             | Source   | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                                                  |
|------------------|----------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|--------------------------------------------------------------|
| EmployeeProjects | Employee | Projects             | projects           | *                   | Project |                      |                    | *                   | The projects an employee is assigned to, through a link table |

### Association: EmployeeSite

| Name         | Source   | Source Property Name | Source Property ID | Source Multiplicity | Target | Target Property Name | Target Property ID | Target Multiplicity | Description                                                         |
|--------------|----------|----------------------|--------------------|---------------------|--------|----------------------|--------------------|---------------------|---------------------------------------------------------------------|
| EmployeeSite | Employee | Site                 | site               | 0..1                | Site   |                      |                    | *                   | The site of an employee's department's cost centre, three tables on |

### Association: EmployeeCitizenships

| Name                 | Source      | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                                      |
|----------------------|-------------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|--------------------------------------------------|
| EmployeeCitizenships | Citizenship | Employee             | employee           | 1                   | Employee | Citizenships         | citizenships       | *                   | Links a citizenship to the employee who holds it |

### Association: CitizenshipCountry

| Name               | Source      | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                                  |
|--------------------|-------------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|----------------------------------------------|
| CitizenshipCountry | Citizenship | Country              | country            | 1                   | Country |                      |                    | *                   | Links a citizenship to the country it is of  |
