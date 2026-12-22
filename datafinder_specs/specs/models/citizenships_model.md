# Citizenships Model

## Sub-Domain: people.hr

### Class: Employee

| Name     | Description                                                   |
|----------|---------------------------------------------------------------|
| Employee | A person on the payroll, who may hold citizenships over time  |

| Property | Id   | Type    | Multiplicity | Key | Description |
|----------|------|---------|--------------|-----|-------------|
| Id       | id   | Integer | 1            | Y   |             |
| Name     | name | String  | 1            |     |             |

### Class: Citizenship

| Name        | Description                                                                                                          |
|-------------|----------------------------------------------------------------------------------------------------------------------|
| Citizenship | A country that an employee is a citizen of, for a range of dates; milestoned, as a change of citizenship is a new row |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| Id       | id | Integer | 1            | Y   |             |

### Class: Country

| Name    | Description |
|---------|-------------|
| Country | A country   |

| Property | Id   | Type   | Multiplicity | Key | Description |
|----------|------|--------|--------------|-----|-------------|
| Code     | code | String | 1            | Y   |             |
| Name     | name | String | 1            |     |             |

### Association: EmployeeCitizenship

| Name                | Source      | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                                      |
|---------------------|-------------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|--------------------------------------------------|
| EmployeeCitizenship | Citizenship | Employee             | employee           | 1                   | Employee | Citizenships         | citizenships       | *                   | Links a citizenship to the employee who holds it |

### Association: CitizenshipCountry

| Name               | Source      | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description                                  |
|--------------------|-------------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|----------------------------------------------|
| CitizenshipCountry | Citizenship | Country              | country            | 1                   | Country |                      |                    | *                   | Links a citizenship to the country it is of  |
