# Tables of places

## DataStore: db (Database)

### Schema: geo

#### Table: locations → ?

| Column    | Type    | Key | Nullable | Property ID |
| --------- | ------- | --- | -------- | ----------- |
| id        | INT     |     | Y        |             |
| place     | VARCHAR |     | Y        |             |
| visits    | INT     |     | Y        |             |
| person_id | INT     |     | Y        |             |
| region_id | INT     |     | Y        |             |

#### Table: people → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | INT     |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

#### Table: regions → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| id     | INT     |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

