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
| Logged Out At | loggedOutAt | DateTime | 0..1       |     | When the employee logged out, if they have |

### Association: EmployeeLogin

| Name          | Source     | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                             |
|---------------|------------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|-----------------------------------------|
| EmployeeLogin | LoginEvent | Employee             | employee           | 1                   | Employee | Logins               | logins             | *                   | Links a login to the employee who made it |

### Class: Level

| Name  | Description                                                                  |
|-------|------------------------------------------------------------------------------|
| Level | The level an employee is at, and the pay band that goes with it; milestoned, as a promotion is a new row |

| Property | Id    | Type    | Multiplicity | Key | Description                                  |
|----------|-------|---------|--------------|-----|----------------------------------------------|
| Id       | id    | Integer | 1            | Y   |                                              |
| Level    | level | Integer | 1            |     | The level the employee is at                 |
| Band     | band  | Integer | 0..1         |     | The pay band the level is in, if it has one  |

### Association: EmployeeLevel

| Name          | Source | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                                |
|---------------|--------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|--------------------------------------------|
| EmployeeLevel | Level  | Employee             | employee           | 1                   | Employee | Levels               | levels             | *                   | Links a level to the employee who is at it |

### Class: Salary

| Name   | Description                                                                         |
|--------|-------------------------------------------------------------------------------------|
| Salary | What an employee is paid, and what is set aside for them; milestoned, as a rise is a new row |

| Property | Id     | Type    | Multiplicity | Key | Description                                     |
|----------|--------|---------|--------------|-----|-------------------------------------------------|
| Id       | id     | Integer | 1            | Y   |                                                 |
| Salary   | salary | Decimal | 1            |     | Pay for a year                                  |
| Budget   | budget | Decimal | 0..1         |     | What is set aside for the employee, if anything |

### Association: EmployeeSalary

| Name           | Source | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                                   |
|----------------|--------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|-----------------------------------------------|
| EmployeeSalary | Salary | Employee             | employee           | 1                   | Employee | Salaries             | salaries           | *                   | Links a salary to the employee who is paid it |

### Class: Review

| Name   | Description                                                                     |
|--------|---------------------------------------------------------------------------------|
| Review | A review of an employee, set for a day and done on another; milestoned, as it can be changed |

| Property      | Id           | Type    | Multiplicity | Key | Description                                 |
|---------------|--------------|---------|--------------|-----|---------------------------------------------|
| Id            | id           | Integer | 1            | Y   |                                             |
| Due Date      | dueDate      | Date    | 1            |     | The day the review is due                   |
| Reviewed On   | reviewedOn   | Date    | 0..1         |     | The day it was done, if it has been         |
| Rating        | rating       | Double  | 1            |     | The rating the employee was given           |
| Target Rating | targetRating | Double  | 0..1         |     | The rating the employee was set, if they were |
| Approved      | approved     | Boolean | 0..1         |     | Whether it was approved, once it has been decided |
| Signed Off    | signedOff    | Boolean | 0..1         |     | Whether the employee signed it off, once they have decided |

### Association: EmployeeReview

| Name           | Source | Source Property Name | Source Property ID | Source Multiplicity | Target   | Target Property Name | Target Property ID | Target Multiplicity | Description                                    |
|----------------|--------|----------------------|--------------------|---------------------|----------|----------------------|--------------------|---------------------|------------------------------------------------|
| EmployeeReview | Review | Employee             | employee           | 1                   | Employee | Reviews              | reviews            | *                   | Links a review to the employee who was reviewed |
