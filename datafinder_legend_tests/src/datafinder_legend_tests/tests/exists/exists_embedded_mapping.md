# Legend Exists Embedded Mapping

Source: legend-engine core_relational `functions/tests/projection/testExists.pure` (`mappingEmbeddedSameTable`: the dependencies of MyClass are embedded in the row of the table mainDenorm, which holds a
dependency name in each row).

## Model: exists_embedded_model.md

## DataStore: db (Database)

### Schema: main

#### Table: mainDenorm → MyClass

| Column  | Type    | Key | Nullable | Property ID       |
|---------|---------|-----|----------|-------------------|
| id      | INT     | PK  | N        | id                |
| name    | VARCHAR |     | Y        | name              |
| depName | VARCHAR |     | Y        | dependencies.name |
