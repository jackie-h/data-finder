# data-finder-specs-sql-clickhouse

The SQL that [data-finder](https://github.com/jackie-h/data-finder) sends to ClickHouse for each of its specs, and the DDL that makes the tables of each suite in
ClickHouse. It is a project of its own so that a user of ClickHouse takes only that: each engine has one (`data-finder-specs-sql-duckdb`, `-spark`, `-oracle`,
`-postgres` and `-clickhouse`), with no Python in it.

It is for the specs of the same version of [data-finder-specs](https://pypi.org/project/data-finder-specs/), which it depends on exactly: the files here are at
the path of the spec there, so `specs/<suite>/<group>/<name>.sql` is the SQL for `<suite>/<group>/<name>.json` (and its `.csv`, the expected result).

- `specs/<suite>/<group>/<name>.sql`: the full SQL that data-finder sends to ClickHouse for the query of the spec. There is none for a spec that the engine does not
  run: the `skip` of the spec's JSON says why.
- `specs/<suite>/schema.sql`: the statements that make the schemas and tables of the suite in ClickHouse. Each is as the driver is given it, with a blank line
  between statements and no terminator added (a block of PL/SQL, for example, has its own `;`). The rows are not in it: `suite.json` of the suite, in
  data-finder-specs, names the CSV of each table.

A schema is a database and a table is in memory. Every column is `Nullable` but a vector, which is `Array(Float32)` because an array cannot be.

The version is the same as data-finder's.

To use it without Python, download the sdist of the version you want from PyPI (this one, and data-finder-specs for the queries and results) and unpack it.
