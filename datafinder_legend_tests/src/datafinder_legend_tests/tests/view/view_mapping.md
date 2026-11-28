# Legend View Mapping

Source: legend-engine core_relational `tests/relationalSetUp.pure` (`db`: the views `orderPnlView`, `accountOrderPnlView` and `interactionViewMaxTime`, and the `simpleRelationalMapping` that maps
OrderPnl, AccountPnl, and the properties of Order and Interaction that read a view). A view is a `Query` section here. Order and Interaction are mapped to a query that joins the view, because a property
of a class cannot read a column of a joined table.

## Model: view_model.md

## DataStore: db (Database)

### Schema: main

#### Table: personTable → Person

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        | id          |
| FIRSTNAME | VARCHAR |     | Y        | firstName   |
| LASTNAME  | VARCHAR |     | Y        | lastName    |

#### Table: accountTable → Account

| Column | Type    | Key | Nullable | Property ID |
|--------|---------|-----|----------|-------------|
| ID     | INT     | PK  | N        | id          |
| name   | VARCHAR |     | Y        | name        |

#### Table: orderTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| accountID | INT     | FK  | Y        |             |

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

#### Query: ORDER_PNL_VIEW → OrderPnl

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

#### Association: OrderPnlOrder

| Source Column | Target Table   | Target Column |
|---------------|----------------|---------------|
| ORDER_ID      | ORDER_WITH_PNL | ID            |

#### Query: ORDER_WITH_PNL → Order

```sql
SELECT o.ID, o.accountID, v.pnl, v.supportContactId
FROM orderTable o
LEFT JOIN ORDER_PNL_VIEW v ON v.ORDER_ID = o.ID
```

| Column           | Type   | Key | Nullable | Property ID |
|------------------|--------|-----|----------|-------------|
| ID               | INT    | PK  | N        | id          |
| accountID        | INT    | FK  | Y        | account     |
| pnl              | DOUBLE |     | Y        | pnl         |
| supportContactId | INT    | FK  | Y        | pnlContact  |

#### Association: OrderAccount

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| accountID     | accountTable | ID            |

#### Association: OrderPnlContact

| Source Column    | Target Table | Target Column |
|------------------|--------------|---------------|
| supportContactId | personTable  | ID            |

#### Query: ACCOUNT_ORDER_PNL → AccountPnl

```sql
SELECT o.accountID AS accountId, SUM(p.pnl) AS orderPnl
FROM orderTable o
LEFT JOIN orderPnlTable p ON p.ORDER_ID = o.ID
GROUP BY o.accountID
```

| Column    | Type   | Key | Nullable | Property ID |
|-----------|--------|-----|----------|-------------|
| accountId | INT    | PK  | N        | accountId   |
| orderPnl  | DOUBLE |     | Y        | pnl         |

#### Association: AccountPnlAccount

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| accountId     | accountTable | ID            |

#### Table: interactionTable

| Column   | Type    | Key | Nullable | Property ID |
|----------|---------|-----|----------|-------------|
| ID       | VARCHAR |     | Y        |             |
| sourceId | INT     | PK  | N        |             |
| targetId | INT     | PK  | N        |             |
| time     | INT     |     | Y        |             |

#### Query: INTERACTION_MAX_TIME

```sql
SELECT sourceId, targetId, MAX(time) AS maxTime
FROM interactionTable
WHERE time > 0
GROUP BY sourceId, targetId
```

| Column   | Type | Key | Nullable | Property ID |
|----------|------|-----|----------|-------------|
| sourceId | INT  | PK  | N        |             |
| targetId | INT  | PK  | N        |             |
| maxTime  | INT  |     | Y        |             |

#### Query: INTERACTION_WITH_MAX_TIME → Interaction

```sql
SELECT i.ID, i.sourceId, i.targetId, v.maxTime
FROM interactionTable i
LEFT JOIN INTERACTION_MAX_TIME v ON i.sourceId = v.sourceId AND i.targetId = v.targetId
```

| Column   | Type    | Key | Nullable | Property ID                              |
|----------|---------|-----|----------|------------------------------------------|
| ID       | VARCHAR |     | Y        | id                                       |
| sourceId | INT     | PK  | N        | sourceId                                 |
| targetId | INT     | PK  | N        | targetId                                 |
| maxTime  | INT     |     | Y        | longestInteractionBetweenSourceAndTarget |
