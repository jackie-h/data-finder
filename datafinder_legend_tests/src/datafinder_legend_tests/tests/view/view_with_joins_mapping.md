# Legend View With Joins Mapping

Source: legend-engine core_relational `tests/query/testView.pure` (`TestMappingWithViewJoins`: Person is mapped on the firm table, and reads its first name and last name from `PersonViewWithDistinct`, a view of
distinct rows that joins the person table to `personViewWithGroupBy`, the view of the oldest age of each person). A view is a `Query` section, and Person is a query that joins the last of them,
because a property cannot read a joined table.

## Model: view_person_model.md

## DataStore: db (Database)

### Schema: main

#### Table: personTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| FIRSTNAME | VARCHAR |     | Y        |             |
| LASTNAME  | VARCHAR |     | Y        |             |
| AGE       | INT     |     | Y        |             |
| FIRMID    | INT     |     | Y        |             |

#### Table: firmTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| LEGALNAME | VARCHAR |     | Y        |             |

#### Query: PERSON_VIEW_WITH_GROUP_BY

```sql
SELECT ID AS id, MAX(AGE) AS maxage
FROM personTable
GROUP BY ID
```

| Column | Type | Key | Nullable | Property ID |
|--------|------|-----|----------|-------------|
| id     | INT  | PK  | N        |             |
| maxage | INT  |     | Y        |             |

#### Query: PERSON_VIEW_WITH_DISTINCT

```sql
SELECT DISTINCT p.ID AS id, p.FIRSTNAME AS firstName, p.LASTNAME AS lastName, p.FIRMID AS firmId
FROM PERSON_VIEW_WITH_GROUP_BY g
LEFT JOIN personTable p ON p.ID = g.id AND p.AGE = g.maxage
```

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| id        | INT     | PK  | Y        |             |
| firstName | VARCHAR | PK  | Y        |             |
| lastName  | VARCHAR | PK  | Y        |             |
| firmId    | INT     | PK  | Y        |             |

#### Query: FIRM_PERSON → Person

```sql
SELECT f.ID AS firmId, v.id AS personId, v.firstName, v.lastName
FROM firmTable f
LEFT JOIN PERSON_VIEW_WITH_DISTINCT v ON f.ID = v.firmId
```

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| firmId    | INT     | PK  | N        |             |
| personId  | INT     | PK  | Y        |             |
| firstName | VARCHAR |     | Y        | firstName   |
| lastName  | VARCHAR |     | Y        | lastName    |
