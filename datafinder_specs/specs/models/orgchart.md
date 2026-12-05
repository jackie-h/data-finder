# Org Chart Model

## Sub-Domain: orgchart

### Class: Employee

| Name     | Description                  |
|----------|------------------------------|
| Employee | An employee in the org chart |

| Property | Id      | Type     | Multiplicity | Key | Description             |
|----------|---------|----------|--------------|-----|-------------------------|
| Id       | id      | Integer  | 1            | Y   |                         |
| Name     | name    | String   | 1            |     | Full name of employee   |
| Start Date | startDate | Date   | 1            |     | The day the employee joined the firm |

### Association: EmployeeManager

| Name            | Source   | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                        |
|-----------------|----------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|------------------------------------|
| EmployeeManager | Employee | Manager              | manager            | 0..1                | Employee | Employees            | employees          | *                   | Links an employee to their manager |

### Class: LoginEvent

| Name       | Description                                 |
|------------|---------------------------------------------|
| LoginEvent | One time an employee logged in              |

| Property     | Id         | Type     | Multiplicity | Key | Description                    |
|--------------|------------|----------|--------------|-----|--------------------------------|
| Id           | id         | Integer  | 1            | Y   |                                |
| Logged In At | loggedInAt | DateTime | 1            |     | When the employee logged in    |

### Association: EmployeeLogin

| Name          | Source     | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                             |
|---------------|------------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|-----------------------------------------|
| EmployeeLogin | LoginEvent | Employee             | employee           | 1                   | Employee | Logins               | logins             | *                   | Links a login to the employee who made it |
