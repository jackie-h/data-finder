# Legend View Distinct Address Mapping

Source: legend-engine core_relational `tests/query/testView.pure` (`TestViewWithDistinctAndJoins`: Person reads its first name and the name of its address from the view `FirstNameAddress`, which is distinct rows
of the first name of the person and the name of the address that the person table joins). A view is a `Query` section, and the name of the address is an embedded object of the view.

## Model: view_person_model.md

## DataStore: db (Database)

### Schema: main

#### Table: personTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| FIRSTNAME | VARCHAR |     | Y        |             |
| ADDRESSID | INT     |     | Y        |             |

#### Table: addressTable

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| ID     | INT     | PK  | N        |             |
| NAME   | VARCHAR |     | Y        |             |

#### Query: FIRST_NAME_ADDRESS → Person

```sql
SELECT DISTINCT p.FIRSTNAME AS firstName, a.NAME AS address
FROM personTable p
LEFT JOIN addressTable a ON a.ID = p.ADDRESSID
```

| Column    | Type    | Key | Nullable | Property ID  |
|-----------|---------|-----|----------|--------------|
| firstName | VARCHAR | PK  | Y        | firstName    |
| address   | VARCHAR | PK  | Y        | address.name |
