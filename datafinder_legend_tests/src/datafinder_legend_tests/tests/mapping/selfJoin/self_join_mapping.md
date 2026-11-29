# Legend Self Join Mapping

Source: legend-engine core_relational `tests/mapping/selfJoin/selfJoin.pure` (`orgTestMapping`: Org is every row of orgTable, and its parent and children are
the rows of the same table, joined on `parentId`; there is no filter).

## Model: ../filter/org_model.md

## DataStore: myDB (Database)

### Schema: main

#### Table: orgTable → Org

| Column   | Type    | Key | Nullable | Property ID |
|----------|---------|-----|----------|-------------|
| id       | INT     | PK  | N        | id          |
| parentId | INT     |     | Y        |             |
| name     | VARCHAR |     | Y        | name        |

#### Association: OrgOrg

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| parentId      | orgTable     | id            |
