# Tables of places

## DataStore: db (Database)

### Schema: geo

#### Table: locations → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| id        | BIGINT  |     | Y        |             |
| place     | VARCHAR |     | Y        |             |
| visits    | BIGINT  |     | Y        |             |
| person_id | BIGINT  |     | Y        |             |
| region_id | BIGINT  |     | Y        |             |

#### Table: people → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | BIGINT  |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

#### Table: regions → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | BIGINT  |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

