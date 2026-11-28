# Legend Simple Filter Mapping

Source: legend-engine core_relational `tests/relationalSetUp.pure` (`simpleRelationalMappingWithFilter`: the Person, Firm and Address of `dbInc`, and the firm with the class mapping filter FirmXFilter,
which is a query here: the firms named 'Firm X'). Person is mapped as in simple_mapping.md.

## Model: simple_model.md

## DataStore: dbInc (Database)

### Schema: main

#### Table: personTable → Person

| Column | Type | Key | Nullable | Property ID |
|--------|------|-----|----------|-------------|
| ID | INT | PK | N | id |
| FIRSTNAME | VARCHAR |  | Y | firstName |
| LASTNAME | VARCHAR |  | Y | lastName |
| AGE | INT |  | Y | age |
| ADDRESSID | INT | FK | Y | address |
| FIRMID | INT | FK | Y | firm |
| MANAGERID | INT | FK | Y | manager |

#### Association: PersonAddress

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| ADDRESSID     | addressTable | ID            |

#### Association: PersonFirm

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| FIRMID        | FIRM_X       | ID            |

#### Association: PersonManager

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| MANAGERID     | personTable  | ID            |

#### Table: firmTable

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        |             |
| LEGALNAME | VARCHAR |     | Y        |             |
| ADDRESSID | INT     |     | Y        |             |

#### Query: FIRM_X → Firm

```sql
SELECT ID, LEGALNAME, ADDRESSID
FROM firmTable
WHERE LEGALNAME = 'Firm X'
```

| Column    | Type    | Key | Nullable | Property ID |
|-----------|---------|-----|----------|-------------|
| ID        | INT     | PK  | N        | id          |
| LEGALNAME | VARCHAR |     | Y        | legalName   |
| ADDRESSID | INT     | FK  | Y        | address     |

#### Association: FirmAddress

| Source Column | Target Table | Target Column |
|---------------|--------------|---------------|
| ADDRESSID     | addressTable | ID            |

#### Table: addressTable → Address

| Column | Type | Key | Nullable | Property ID |
|--------|------|-----|----------|-------------|
| ID | INT | PK | N | id |
| NAME | VARCHAR |  | Y | name |
| STREET | VARCHAR |  | Y | street |
| COMMENTS | VARCHAR |  | Y | comments |
