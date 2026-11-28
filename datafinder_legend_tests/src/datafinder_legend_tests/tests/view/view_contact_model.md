# Legend View Contact Model

Source: legend-engine core_relational `tests/testModel/simpleTestModel.pure` (Order, and the Person and Firm of its `pnlContact`).

## Sub-Domain: viewcontact

### Class: Order

| Name  | Description |
|-------|-------------|
| Order |             |

| Property | Id       | Type    | Multiplicity | Key | Description |
|----------|----------|---------|--------------|-----|-------------|
| Id       | id       | Integer | 1            | Y   |             |
| Quantity | quantity | Double  | 0..1         |     |             |

### Class: Person

| Name   | Description |
|--------|-------------|
| Person |             |

| Property | Id       | Type   | Multiplicity | Key | Description |
|----------|----------|--------|--------------|-----|-------------|
| LastName | lastName | String | 0..1         | Y   |             |

### Class: Firm

| Name | Description |
|------|-------------|
| Firm |             |

| Property  | Id        | Type   | Multiplicity | Key | Description |
|-----------|-----------|--------|--------------|-----|-------------|
| LegalName | legalName | String | 0..1         | Y   |             |

### Association: OrderPnlContact

| Name            | Source | Source Property Name | Source Property ID | Source Multiplicity | Target | Target Property Name | Target Property ID | Target Multiplicity | Description |
|-----------------|--------|----------------------|--------------------|---------------------|--------|----------------------|--------------------|---------------------|-------------|
| OrderPnlContact | Order  | PnlContact           | pnlContact         | 0..1                | Person |                      |                    | *                   |             |

### Association: PersonFirm

| Name       | Source | Source Property Name | Source Property ID | Source Multiplicity | Target | Target Property Name | Target Property ID | Target Multiplicity | Description |
|------------|--------|----------------------|--------------------|---------------------|--------|----------------------|--------------------|---------------------|-------------|
| PersonFirm | Person | Firm                 | firm               | 0..1                | Firm   |                      |                    | *                   |             |
