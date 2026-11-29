# data-finder-specs

Language neutral specs for [data-finder](https://github.com/jackie-h/data-finder). This package holds data
files only, with no Python, except one script: `specs/tpch_bih/generate_data.py` generates the rows of the `tpch_bih` suite.

- `specs/models/`, `specs/mappings/`: the example models and mappings (Markdown); a mapping names its model by a relative path.
- `specs/data/`: the rows the specs run against (CSV).
- `specs/<suite>/`: a suite is the specs that run against one set of tables. `schema.sql` drops what an earlier run made and creates its schemas and tables
  (types INT, VARCHAR, DOUBLE, DATE, TIMESTAMP, BOOLEAN, and VECTOR(n), which an engine makes its own array of floats),
  and `suite.json` names, for each table as the mapping reads it, the CSV in `specs/data` that holds its rows. A suite whose data is too big to ship
  (`tpch_bih`, the TPC-BiH benchmark at scale factor 0.001) has no CSV files: its `suite.json` has a `generate` entry, the script that writes the CSV
  files that `data` names (`python specs/tpch_bih/generate_data.py --out DIR`; it needs `duckdb`, with its `tpch` extension, and gives the same rows every
  time). Run it, and load each table from the file it wrote.
- `specs/<suite>/<group>/`: the finder specs, each a JSON file with the query (a tree of calls of the finder API, and
  the same query as Python in `query_text`), the finder and mapping it reads, and the checks, and a CSV of the expected
  result: a row of column names, a row of types (`Integer`, `Double`, `String[0..1]`, `Date`, ...), then the rows. A
  missing value is an empty cell and the empty string is `""`. The full SQL that an engine sends to its database for the query is not here: each engine's is a
  project of its own (`datafinder_specs_sql/<engine>`), with a `specs/<suite>/<group>/<name>.sql` at the path of the spec (none for an engine the
  spec is skipped for). The JSON may also have `sql_not_contains` fragments that the SQL must not contain. `skip` gives, per
  backend, why a spec does not apply, and `approximate` compares doubles to a relative 1e-9.

The SQL that each engine sends, and the DDL of the tables of each suite in its spelling, are the projects of the engines, which you take one at a time:
`data-finder-specs-sql-duckdb`, `-spark`, `-oracle`, `-postgres` and `-clickhouse`. Each reads exactly this version of data-finder-specs and has the files at the path of
the spec here.

The version is the same as data-finder's.

To use it without Python, download the sdist of the version you want from PyPI and unpack it.
