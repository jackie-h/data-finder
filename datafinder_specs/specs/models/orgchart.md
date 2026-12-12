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
| Review Date | reviewDate | Date  | 0..1         |     | The day the employee's first review is due |
| Level    | level   | Integer  | 1            |     | The level the employee is at |
| Band     | band    | Integer  | 0..1         |     | The pay band the employee is in, if there is one |
| Rating   | rating  | Double   | 1            |     | The latest rating of the employee |
| Target Rating | targetRating | Double | 0..1   |     | The rating the employee is set, if there is one |
| Salary   | salary  | Decimal  | 1            |     | Pay for a year |
| Budget   | budget  | Decimal  | 0..1         |     | What is set aside for the employee, if anything |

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
| Logged Out At | loggedOutAt | DateTime | 0..1       |     | When the employee logged out, if they have |

### Association: EmployeeLogin

| Name          | Source     | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                             |
|---------------|------------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|-----------------------------------------|
| EmployeeLogin | LoginEvent | Employee             | employee           | 1                   | Employee | Logins               | logins             | *                   | Links a login to the employee who made it |
