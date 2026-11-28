# Legend View Model

Source: legend-engine core_relational `tests/testModel/simpleTestModel.pure` (the classes the view tests read: Account, Order, OrderPnl, AccountPnl, Person and Interaction). The properties
of Order and Interaction that Legend reads through a database view (`pnl`, `pnlContact`, `longestInteractionBetweenSourceAndTarget`) are here too.

## Sub-Domain: view

### Class: Person

| Name   | Description |
|--------|-------------|
| Person |             |

| Property  | Id        | Type    | Multiplicity | Key | Description |
|-----------|-----------|---------|--------------|-----|-------------|
| Id        | id        | Integer | 1            | Y   |             |
| FirstName | firstName | String  | 1            |     |             |
| LastName  | lastName  | String  | 1            |     |             |

### Class: Account

| Name    | Description |
|---------|-------------|
| Account |             |

| Property | Id   | Type    | Multiplicity | Key | Description |
|----------|------|---------|--------------|-----|-------------|
| Id       | id   | Integer | 1            | Y   |             |
| Name     | name | String  | 1            |     |             |

### Class: Order

| Name  | Description |
|-------|-------------|
| Order |             |

| Property | Id  | Type    | Multiplicity | Key | Description |
|----------|-----|---------|--------------|-----|-------------|
| Id       | id  | Integer | 1            | Y   |             |
| Pnl      | pnl | Double  | 0..1         |     |             |

### Class: OrderPnl

| Name     | Description |
|----------|-------------|
| OrderPnl |             |

| Property           | Id                 | Type    | Multiplicity | Key | Description |
|--------------------|--------------------|---------|--------------|-----|-------------|
| OrderId            | orderId            | Integer | 1            | Y   |             |
| Pnl                | pnl                | Double  | 1            |     |             |
| SupportContactName | supportContactName | String  | 0..1         |     |             |

### Class: AccountPnl

| Name       | Description |
|------------|-------------|
| AccountPnl |             |

| Property  | Id        | Type    | Multiplicity | Key | Description |
|-----------|-----------|---------|--------------|-----|-------------|
| AccountId | accountId | Integer | 1            | Y   |             |
| Pnl       | pnl       | Double  | 0..1         |     |             |

### Class: Interaction

| Name        | Description |
|-------------|-------------|
| Interaction |             |

| Property                                | Id                                 | Type    | Multiplicity | Key | Description |
|-----------------------------------------|------------------------------------|---------|--------------|-----|-------------|
| Id                                      | id                                 | String  | 1            |     |             |
| SourceId                                | sourceId                           | Integer | 1            | Y   |             |
| TargetId                                | targetId                           | Integer | 1            | Y   |             |
| LongestInteractionBetweenSourceAndTarget | longestInteractionBetweenSourceAndTarget | Integer | 0..1 |     |             |

### Association: OrderAccount

| Name         | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| OrderAccount | Order  | Account              | account            | 0..1                | Account | Orders               | orders             | *                   |             |

### Association: OrderPnlContact

| Name            | Source | Source Property Name | Source Property ID | Source Multiplicity | Target | Target Property Name | Target Property ID | Target Multiplicity | Description |
|-----------------|--------|----------------------|--------------------|---------------------|--------|----------------------|--------------------|---------------------|-------------|
| OrderPnlContact | Order  | PnlContact           | pnlContact         | 0..1                | Person |                      |                    | *                   |             |

### Association: AccountPnlAccount

| Name               | Source     | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------------|------------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| AccountPnlAccount  | AccountPnl | Account              | account            | 0..1                | Account | AccountPnl           | accountPnl         | 0..1                | |

### Association: OrderPnlOrder

| Name          | Source   | Source Property Name | Source Property ID | Source Multiplicity | Target | Target Property Name | Target Property ID | Target Multiplicity | Description |
|---------------|----------|----------------------|--------------------|---------------------|--------|----------------------|--------------------|---------------------|-------------|
| OrderPnlOrder | OrderPnl | Order                | order              | 0..1                | Order  |                      |                    | *                   |             |
