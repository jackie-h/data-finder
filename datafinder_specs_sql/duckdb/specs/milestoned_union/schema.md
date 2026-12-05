# Tables of milestoned_union

## DataStore: db (Database)

### Schema: main

#### Table: OrderTable → ?

| Column | Type | Key | Nullable | Property ID |
| ------ | ---- | --- | -------- | ----------- |
| id     | INT  |     | Y        |             |
| prodFk | INT  |     | Y        |             |

#### Table: ProductClassificationTableWithBusinessSnapshotMilestoning → ?

| Column           | Type    | Key | Nullable | Property ID |
| ---------------- | ------- | --- | -------- | ----------- |
| type             | VARCHAR |     | Y        |             |
| type_description | VARCHAR |     | Y        |             |
| snapshotDate     | DATE    |     | Y        |             |

#### Table: ProductTableWithBusinessSnapshotMilestoning → ?

| Column       | Type    | Key | Nullable | Property ID |
| ------------ | ------- | --- | -------- | ----------- |
| id           | INT     |     | Y        |             |
| name         | VARCHAR |     | Y        |             |
| type         | VARCHAR |     | Y        |             |
| snapshotDate | DATE    |     | Y        |             |

