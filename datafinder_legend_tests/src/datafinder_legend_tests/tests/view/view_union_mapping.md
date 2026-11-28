# Legend View Union Mapping

Source: legend-engine core_relational `tests/projection/testView.pure` (`unionOnViewsMapping`: OrderPnl is the union of two views of the order pnl table, the orders with a pnl above zero and
the ones with a pnl of zero or less, and Order is a table). A view is a `Query` section, and each is a set of OrderPnl.

## Model: view_model.md

## DataStore: db (Database)

### Schema: main

#### Table: accountTable → Account

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| ID     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | name        |

#### Table: orderTable → Order

| Column    | Type | Key | Nullable | Property ID |
|-----------|------|-----|----------|-------------|
| ID        | INT  | PK  | N        | id          |
| accountID | INT  | FK  | Y        | account     |

#### Association: OrderAccount

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| accountID     | accountTable | ID            |

#### Table: orderPnlTable

| Column   | Type   | Key | Nullable | Property ID |
|----------|--------|-----|----------|-------------|
| ORDER_ID | INT    | PK  | N        |             |
| pnl      | DOUBLE |     | Y        |             |

#### Table: salesPersonTable

| Column     | Type    | Key | Nullable | Property ID |
|------------|---------|-----|----------|-------------|
| PERSON_ID  | INT     | PK  | N        |             |
| ACCOUNT_ID | INT     | PK  | N        |             |
| NAME       | VARCHAR |     | Y        |             |

#### Query: ORDER_PNL_VIEW → OrderPnl (set: nonNeg)

```sql
SELECT DISTINCT p.ORDER_ID, p.pnl, a.ID AS accountId, s.NAME AS supportContact, s.PERSON_ID AS supportContactId
FROM orderPnlTable p
LEFT JOIN orderTable o ON p.ORDER_ID = o.ID
LEFT JOIN accountTable a ON o.accountID = a.ID
LEFT JOIN salesPersonTable s ON o.accountID = s.ACCOUNT_ID
WHERE p.pnl > 0
```

| Column           | Type    | Key | Nullable | Property ID        |
|------------------|---------|-----|----------|--------------------|
| ORDER_ID         | INT     | PK  | N        | orderId            |
| pnl              | DOUBLE  | PK  | Y        | pnl                |
| accountId        | INT     | PK  | Y        |                    |
| supportContact   | VARCHAR | PK  | Y        | supportContactName |
| supportContactId | INT     | PK  | Y        |                    |

#### Association: OrderPnlOrder (source set: nonNeg)

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| ORDER_ID      | orderTable   | ID            |

#### Query: ORDER_NEGATIVE_PNL_VIEW → OrderPnl (set: neg)

```sql
SELECT DISTINCT p.ORDER_ID, p.pnl, a.ID AS accountId, s.NAME AS supportContact, s.PERSON_ID AS supportContactId
FROM orderPnlTable p
LEFT JOIN orderTable o ON p.ORDER_ID = o.ID
LEFT JOIN accountTable a ON o.accountID = a.ID
LEFT JOIN salesPersonTable s ON o.accountID = s.ACCOUNT_ID
WHERE p.pnl <= 0
```

| Column           | Type    | Key | Nullable | Property ID        |
|------------------|---------|-----|----------|--------------------|
| ORDER_ID         | INT     | PK  | N        | orderId            |
| pnl              | DOUBLE  | PK  | Y        | pnl                |
| accountId        | INT     | PK  | Y        |                    |
| supportContact   | VARCHAR | PK  | Y        | supportContactName |
| supportContactId | INT     | PK  | Y        |                    |

#### Association: OrderPnlOrder (source set: neg)

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| ORDER_ID      | orderTable   | ID            |

