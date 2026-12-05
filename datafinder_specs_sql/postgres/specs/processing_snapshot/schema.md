# Tables of processing_snapshot

## DataStore: db (Database)

### Schema: mkt

#### Table: positions → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | INT     |     | Y        |             |
| symbol | VARCHAR |     | Y        |             |

#### Table: quotes → ?

| Column   | Type      | Key | Nullable | Property ID |
| -------- | --------- | --- | -------- | ----------- |
| id       | INT       |     | Y        |             |
| symbol   | VARCHAR   |     | Y        |             |
| price    | DOUBLE    |     | Y        |             |
| taken_at | TIMESTAMP |     | Y        |             |

