# Legend View Contact Mapping

Source: legend-engine core_relational `tests/relationalSetUp.pure` (`MappingWithInnerJoinAndEmbeddedMapping`: the `pnlContact` of an Order is the person of the sales person of its account, joined with an inner join to the view `PersonFirmView`,
which gives the last name of the person and the legal name of its firm). A view is a `Query` section, the two of them read one another, and Order is a query that joins the last, because a property cannot read a joined table.

## Model: view_contact_model.md

## DataStore: db (Database)

### Schema: main

#### Table: personTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| LASTNAME  | VARCHAR |     | Y        |             |
| FIRMID    | INT     |     | Y        |             |

#### Table: firmTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| LEGALNAME | VARCHAR |     | Y        |             |

#### Table: orderTable

| Column    | Type   | Key | Nullable | Property ID |
|-----------|--------|-----|----------|-------------|
| ID        | INT    | PK  | N        |             |
| accountID | INT    |     | Y        |             |
| quantity  | DOUBLE |     | Y        |             |

#### Table: salesPersonTable

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|-------------|
| PERSON_ID  | INT     | PK  | N        |             |
| ACCOUNT_ID | INT     | PK  | N        |             |
| NAME       | VARCHAR |     | Y        |             |

#### Query: PERSON_FIRM_VIEW

```sql
SELECT p.ID AS PERSON_ID, p.LASTNAME AS lastName, f.LEGALNAME AS firm_name
FROM personTable p
LEFT JOIN firmTable f ON f.ID = p.FIRMID
```

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| PERSON_ID | INT     | PK  | N        |             |
| lastName  | VARCHAR |     | Y        |             |
| firm_name | VARCHAR |     | Y        |             |

#### Query: SALES_PERSON_OF_ACCOUNT

```sql
SELECT s.ACCOUNT_ID, v.PERSON_ID, v.lastName, v.firm_name
FROM salesPersonTable s
INNER JOIN PERSON_FIRM_VIEW v ON s.PERSON_ID = v.PERSON_ID
```

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|-------------|
| ACCOUNT_ID | INT     | PK  | N        |             |
| PERSON_ID  | INT     | PK  | N        |             |
| lastName   | VARCHAR |     | Y        |             |
| firm_name  | VARCHAR |     | Y        |             |

#### Query: ORDER_WITH_CONTACT → Order

```sql
SELECT o.ID, o.quantity, c.lastName, c.firm_name
FROM orderTable o
LEFT JOIN SALES_PERSON_OF_ACCOUNT c ON o.accountID = c.ACCOUNT_ID
```

| Column    | Type    | Key | Nullable | Property ID                |
|-----------|---------|-----|----------|----------------------------|
| ID        | INT     | PK  | N        | id                         |
| quantity  | DOUBLE  |     | Y        | quantity                   |
| lastName  | VARCHAR |     | Y        | pnlContact.lastName        |
| firm_name | VARCHAR |     | Y        | pnlContact.firm.legalName  |
