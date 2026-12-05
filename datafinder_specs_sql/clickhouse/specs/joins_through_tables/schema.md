# Tables of joins_through_tables

## DataStore: db (Database)

### Schema: hr

#### Table: countries → ?

| Column | Type    | Key | Nullable | Property ID |
| ------ | ------- | --- | -------- | ----------- |
| code   | VARCHAR |     | Y        |             |
| name   | VARCHAR |     | Y        |             |

#### Table: country_refs → ?

| Column     | Type    | Key | Nullable | Property ID |
| ---------- | ------- | --- | -------- | ----------- |
| ref        | INT     |     | Y        |             |
| code       | VARCHAR |     | Y        |             |
| valid_from | DATE    |     | Y        |             |
| valid_to   | DATE    |     | Y        |             |

#### Table: employees → ?

| Column       | Type    | Key | Nullable | Property ID |
| ------------ | ------- | --- | -------- | ----------- |
| id           | INT     |     | Y        |             |
| name         | VARCHAR |     | Y        |             |
| street       | VARCHAR |     | Y        |             |
| home_country | INT     |     | Y        |             |
| citizen_ref  | INT     |     | Y        |             |

