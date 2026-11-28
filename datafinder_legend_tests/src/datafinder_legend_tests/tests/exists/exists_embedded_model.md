# Legend Exists Embedded Model

Source: legend-engine core_relational `functions/tests/projection/testExists.pure` (MyClass and Dependency, the classes the exists tests use).

## Sub-Domain: exists

### Class: MyClass

| Name    | Description |
|---------|-------------|
| MyClass |             |

| Property | Id   | Type    | Multiplicity | Key | Description |
|----------|------|---------|--------------|-----|-------------|
| Id       | id   | Integer | 1            | Y   |             |
| Name     | name | String  | 1            |     |             |

### Class: Dependency

| Name       | Description |
|------------|-------------|
| Dependency |             |

| Property | Id   | Type   | Multiplicity | Key | Description |
|----------|------|--------|--------------|-----|-------------|
| Name     | name | String | 1            | Y   |             |

### Association: MyClassDependencies

| Name               | Source  | Source Property Name | Source Property ID | Source Multiplicity | Target     | Target Property Name | Target Property ID | Target Multiplicity | Description |
|--------------------|---------|----------------------|--------------------|---------------------|------------|----------------------|--------------------|---------------------|-------------|
| MyClassDependencies | MyClass | Dependencies         | dependencies       | *                   | Dependency |                      |                    | 1                   |             |
