# Legend View Person Model

Source: legend-engine core_relational `tests/testModel/simpleTestModel.pure` (Person and Address, the properties the view tests of `tests/query/testView.pure` read).

## Sub-Domain: viewperson

### Class: Person

| Name   | Description |
|--------|-------------|
| Person |             |

| Property  | Id        | Type   | Multiplicity | Key | Description |
|-----------|-----------|--------|--------------|-----|-------------|
| FirstName | firstName | String | 1            | Y   |             |
| LastName  | lastName  | String | 0..1         |     |             |

### Class: Address

| Name    | Description |
|---------|-------------|
| Address |             |

| Property | Id   | Type   | Multiplicity | Key | Description |
|----------|------|--------|--------------|-----|-------------|
| Name     | name | String | 0..1         | Y   |             |

### Association: PersonAddress

| Name          | Source | Source Property Name | Source Property ID | Source Multiplicity | Target  | Target Property Name | Target Property ID | Target Multiplicity | Description |
|---------------|--------|----------------------|--------------------|---------------------|---------|----------------------|--------------------|---------------------|-------------|
| PersonAddress | Person | Address              | address            | 0..1                | Address |                      |                    | *                   |             |
