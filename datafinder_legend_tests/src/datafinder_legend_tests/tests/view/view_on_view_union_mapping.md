# Legend View On View Union Mapping

Source: legend-engine core_relational `tests/projection/testView.pure` (`unionOnViewOnViewMapping`: OrderPnl is the union of two views, each of them a view of the order pnl table: the orders with a pnl above
zero and the ones with a pnl of zero or less, and Order is a table). A view is a `Query` section, one that reads another is a view on a view (it gives all the columns of the view it reads, because a view of distinct rows has every column as its key), and each of the last two is a set of OrderPnl.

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

#### Query: ORDER_PNL_VIEW

```sql
SELECT DISTINCT p.ORDER_ID, p.pnl, a.ID AS accountId, s.NAME AS supportContact, s.PERSON_ID AS supportContactId
FROM orderPnlTable p
LEFT JOIN orderTable o ON p.ORDER_ID = o.ID
LEFT JOIN accountTable a ON o.accountID = a.ID
LEFT JOIN salesPersonTable s ON o.accountID = s.ACCOUNT_ID
WHERE p.pnl > 0
```

| Column           | Type    | Key | Nullable | Property ID |
|------------------|---------|-----|----------|-------------|
| ORDER_ID         | INT     | PK  | N        |             |
| pnl              | DOUBLE  | PK  | Y        |             |
| accountId        | INT     | PK  | Y        |             |
| supportContact   | VARCHAR | PK  | Y        |             |
| supportContactId | INT     | PK  | Y        |             |

#### Query: ORDER_NEGATIVE_PNL_VIEW

```sql
SELECT DISTINCT p.ORDER_ID, p.pnl, a.ID AS accountId, s.NAME AS supportContact, s.PERSON_ID AS supportContactId
FROM orderPnlTable p
LEFT JOIN orderTable o ON p.ORDER_ID = o.ID
LEFT JOIN accountTable a ON o.accountID = a.ID
LEFT JOIN salesPersonTable s ON o.accountID = s.ACCOUNT_ID
WHERE p.pnl <= 0
```

| Column           | Type    | Key | Nullable | Property ID |
|------------------|---------|-----|----------|-------------|
| ORDER_ID         | INT     | PK  | N        |             |
| pnl              | DOUBLE  | PK  | Y        |             |
| accountId        | INT     | PK  | Y        |             |
| supportContact   | VARCHAR | PK  | Y        |             |
| supportContactId | INT     | PK  | Y        |             |

#### Query: ORDER_PNL_VIEW_ON_VIEW → OrderPnl (set: nonNeg)

```sql
SELECT ORDER_ID, pnl, accountId, supportContact, supportContactId
FROM ORDER_PNL_VIEW
```

| Column   | Type   | Key | Nullable | Property ID |
|----------|--------|-----|----------|-------------|
| ORDER_ID         | INT     | PK  | N        | orderId     |
| pnl              | DOUBLE  | PK  | Y        | pnl         |
| accountId        | INT     | PK  | Y        |             |
| supportContact   | VARCHAR | PK  | Y        |             |
| supportContactId | INT     | PK  | Y        |             |

#### Association: OrderPnlOrder (source set: nonNeg)

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| ORDER_ID      | orderTable   | ID            |

#### Query: ORDER_NEGATIVE_PNL_VIEW_ON_VIEW → OrderPnl (set: neg)

```sql
SELECT ORDER_ID, pnl, accountId, supportContact, supportContactId
FROM ORDER_NEGATIVE_PNL_VIEW
```

| Column   | Type   | Key | Nullable | Property ID |
|----------|--------|-----|----------|-------------|
| ORDER_ID         | INT     | PK  | N        | orderId     |
| pnl              | DOUBLE  | PK  | Y        | pnl         |
| accountId        | INT     | PK  | Y        |             |
| supportContact   | VARCHAR | PK  | Y        |             |
| supportContactId | INT     | PK  | Y        |             |

#### Association: OrderPnlOrder (source set: neg)

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| ORDER_ID      | orderTable   | ID            |

