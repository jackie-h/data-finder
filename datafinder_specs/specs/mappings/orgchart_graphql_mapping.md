# Org Chart GraphQL Mapping

## Model: ../models/orgchart.md

## Endpoint: http://localhost:4000/graphql (filter: where, sort: order_by, limit: limit)

### Query: employees → Employee

| Field | Property ID |
|-------|-------------|
| id    | id          |
| name  | name        |
| startDate | startDate |
| lastLogin | lastLogin |

#### Association: EmployeeManager

| GraphQL Field |
|---------------|
| manager       |
