# Legend Milestoning Propagation Model

Source: legend-engine core_relational `milestoning/tests/milestoningModel.pure` (the Product, NewActivityInfo, System and SystemDescription subset the propagation tests use).
Product and SystemDescription are business temporal in Legend and NewActivityInfo and System are not.

## Sub-Domain: milestoning

### Class: Product

| Name    | Description |
|---------|-------------|
| Product |             |

| Property | Id | Type    | Multiplicity | Key | Description |
|----------|----|---------|--------------|-----|-------------|
| Id       | id | Integer | 1            | Y   |             |

### Class: NewActivityInfo

| Name            | Description |
|-----------------|-------------|
| NewActivityInfo |             |

| Property  | Id        | Type   | Multiplicity | Key | Description |
|-----------|-----------|--------|--------------|-----|-------------|
| CreatedBy | createdBy | String | 0..1         |     |             |

### Association: ProductNewActivity

| Name               | Source  | Source Property Name | Source Property ID | Source Multiplicity | Target          | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------------|---------|----------------------|--------------------|---------------------|-----------------|----------------------|--------------------|---------------------|-------------|
| ProductNewActivity | Product | NewActivity          | newActivity        | 0..1                | NewActivityInfo |                      |                    | *                   |             |

### Association: ProductCancelActivity

| Name                  | Source  | Source Property Name | Source Property ID | Source Multiplicity | Target          | Target Property Name | Target Property ID | Target Multiplicity | Description |
|-----------------------|---------|----------------------|--------------------|---------------------|-----------------|----------------------|--------------------|---------------------|-------------|
| ProductCancelActivity | Product | CancelActivity       | cancelActivity     | 0..1                | NewActivityInfo |                      |                    | *                   |             |

### Class: System

| Name   | Description |
|--------|-------------|
| System |             |

| Property | Id   | Type   | Multiplicity | Key | Description |
|----------|------|--------|--------------|-----|-------------|
| Name     | name | String | 1            | Y   |             |

### Class: SystemDescription

| Name              | Description |
|-------------------|-------------|
| SystemDescription |             |

| Property    | Id          | Type   | Multiplicity | Key | Description |
|-------------|-------------|--------|--------------|-----|-------------|
| Description | description | String | 0..1         |     |             |

### Association: ProductSystem

| Name          | Source  | Source Property Name | Source Property ID | Source Multiplicity | Target | Target Property Name | Target Property ID | Target Multiplicity | Description |
|---------------|---------|----------------------|--------------------|---------------------|--------|----------------------|--------------------|---------------------|-------------|
| ProductSystem | Product | ReferenceSystem      | referenceSystem    | 0..1                | System |                      |                    | *                   |             |

### Association: SystemSystemDescription

| Name                   | Source | Source Property Name | Source Property ID | Source Multiplicity | Target            | Target Property Name | Target Property ID | Target Multiplicity | Description |
|------------------------|--------|----------------------|--------------------|---------------------|-------------------|----------------------|--------------------|---------------------|-------------|
| SystemSystemDescription | System | SystemDescription    | systemDescription  | 0..1                | SystemDescription |                      |                    | *                   |             |
