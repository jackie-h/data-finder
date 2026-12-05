# Tables of bitemporal_dates

## DataStore: db (Database)

### Schema: dated

#### Table: quotes → ?

| Column | Type      | Key | Nullable | Property ID |
| ------ | --------- | --- | -------- | ----------- |
| code   | VARCHAR   |     | Y        |             |
| amount | DOUBLE    |     | Y        |             |
| in_z   | TIMESTAMP |     | Y        |             |
| out_z  | TIMESTAMP |     | Y        |             |
| from_z | DATE      |     | Y        |             |
| thru_z | DATE      |     | Y        |             |

