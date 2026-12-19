# Agent Instructions

## Environment

- This project uses `uv` and a `.venv`. Run Python scripts with `uv run` rather than invoking `python` directly.
- Run the full test suite with `uv run --extra test pytest`. The root project's test dependencies are in the `test` optional dependency group.
- Add packages with `uv add`, not `pip install`.

## Before raising a PR

- Run `uv run --extra test pytest` and `uv run pyright` before raising a PR and before every push, and fix what fails. CI runs both, and a pyright error fails the build even when the tests pass: fix the type, and do not add an ignore comment to silence it. The default test run needs no Docker and no Java: it runs DuckDB and ClickHouse live, and checks the recorded SQL of every engine, Spark, Oracle and PostgreSQL included, without a database (`datafinder_examples/tests/test_recorded_sql.py`).
- Do not run the Spark, Oracle and PostgreSQL tests (`-m spark`, `-m oracle`, `-m postgres`, or `-m ""` for everything) as a matter of course: they are slow and CI runs them in their own jobs, one for each engine (`integration-spec-tests.yml`). Oracle and PostgreSQL need Docker and Spark needs Java. Run them only when the change is for those backends specifically (their engine, dialect, reader or DDL, or a spec that has a Spark, Oracle or PostgreSQL `skip`), and then only for the backend that the change is for.

## Dependencies

- Keep library dependencies to a minimum.
- Add a dependency to the sub-project that needs it, using the appropriate optional dependency group.
- Add a dependency to the root project only when all sub-projects need it.

## Models and Tests

- Prefer reusable finder specs in `datafinder_examples_tests` over backend-specific unit tests when behavior can be expressed as a finder query and expected result.
- Put shared example models, mappings, and fixture data in `datafinder_specs/specs/{models,mappings,data}` (a data-only project, published as `data-finder-specs` and versioned with data-finder; `datafinder_examples.example_path` reads it); have backend test suites run the shared specs against their engine.
- Update the shared model and example/test data when a feature needs new schema or representative rows. Use individual unit tests for behavior that cannot be covered by a finder spec.

### Writing correctness tests

- Always write correctness tests as spec tests, not unit tests. A spec is a `TestExpectation(name, query)` in `datafinder_examples_tests` (a finder query) with its expected columns and rows in a CSV, and, where the SQL itself matters, the full SQL in a `.sql` file (or `sql_not_contains` fragments in its JSON); every engine's suite runs it through the shared example mappings and data. Add the spec to the file for the mapping it reads, next to the specs of the same kind (aggregates in `finance_group_by_specs`, date functions in `orgchart_specs` (the start date of an employee) or `companies_constant_specs`).
- Compute the expected result independently of the code under test: from Python (`datetime`, `math`, `decimal`) or numpy (`np.quantile`), in a scratch script or by hand, and write it in the CSV; never copy what the engine returned. A test that only checks the generated SQL text does not show that the query is right.
- Check the cases that break a function, not only the one that works: boundaries (the end of a year, a leap day, a negative direction), a missing value, and each variant of an option.
- Reuse and extend the existing models, mappings, data and specs as much as possible; do not make a new model for one feature. When a feature needs a column, a row or a mapping, add it to the existing one, update the existing specs that its data changes, and then write the new spec. Adding data is fine: a spec that compares against the whole table (`<`, `>`, counts) is updated for the new rows, not worked around. A new model or dataset is for behaviour that no existing one can hold. A `constant(value)` gives a one-row spec with no data of its own, and suits a function of a value, but it is not a reason to avoid extending the data.
- Use a unit test only for what no finder query can show: an error that is raised, the type an expression has, or the SQL written for an engine that has no live runner (Databricks). Say in its docstring where the behaviour itself is specced.

### Where a unit test goes

- A unit test is in the test file of the module it tests, in the `tests` folder of the project that has the module: `attribute.py` is tested in `test_attribute.py`, `model/relational.py` in `model/tests/test_relational.py`. Do not make a test file for a feature that cuts across modules; put each test where its subject is defined. (`test_<engine>_specs.py` runs every suite of the shared specs on an engine, written from `SUITES`, so that a new spec runs on every engine and is not listed for any; it is not a unit test.)

### Spec files

- A spec is written as files in `datafinder_specs/specs/<suite>/<group>/`, which are the master of what it expects, and as a `TestExpectation(name, query)` in `datafinder_examples_tests`, which holds only the query. The files are `<name>.json` (the query recorded from the Python, the finder and mapping, the file of the result, `skip` reasons per backend, `approximate`, `sql_not_contains`, and for a query that ends in `to_view(...)`: `order_by`, the view's columns its rows are read back in, and `comments`, whether its columns are commented; the harness creates the view with the runner's `create_or_replace` and reads it with `select_view`), `<name>.csv` (the expected result, with the type of each column in the names of the model: `Integer`, `Double`, `String[0..1]`, `Date`, ...; a missing value is an empty cell, the empty string is `""`) and, in the project of each engine (`datafinder_specs_sql/<engine>/specs/<suite>/<group>/<name>.sql`, for each of `duckdb`, `spark`, `oracle`, `postgres` and `clickhouse`), the full SQL that the engine sends to its database (every spec has one for each engine it is not skipped for; for a view it is each statement the engine runs to create it, one to a line: its schema and the CREATE of the view, as the engine's `view_ddl` gives them). The project of an engine also has the DDL of each suite in its spelling, `specs/<suite>/schema.sql`, which `write_spec_files.py` writes from the suite's own `schema.sql` (`engine_ddl.py`) and the engine's tests run to make their tables. Each engine's project is released on its own as `data-finder-specs-sql-<engine>`, at the data-finder version, and reads exactly that version of `data-finder-specs`. A suite is the specs that run against one set of tables (`schema.sql` drops what an earlier run made and creates its schemas and tables, written by hand, and `suite.json` names the CSV of the rows of each table; an engine's tests load a suite with `suite_data`: `load_duckdb`, or `tables` for Spark (`datafinder_spark/tests/test_spark_specs.py` runs every suite on Spark in the process, which needs Java and does not run by default: `uv run pytest -m spark` runs it, and `.github/workflows/integration-spec-tests.yml` runs it in CI; a spec Spark cannot run has a `"spark"` reason in the `skip` of its JSON; `datafinder_oracle/tests/test_oracle_specs.py` runs them on Oracle XE in a container, which needs Docker and is skipped without it, and `"oracle"` is the reason there; `datafinder_postgres/tests/test_postgres_specs.py` runs them on PostgreSQL with pgvector in a container, the same way, with `"postgres"` as the reason; `datafinder_clickhouse/tests/test_clickhouse_specs.py` runs them on ClickHouse in the process (chDB, as DuckDB runs), with `"clickhouse"` as the reason; neither runs by default: `uv run pytest -m oracle` and `uv run pytest -m postgres` run them, and `.github/workflows/integration-spec-tests.yml` runs them in CI on Python 3.11), and write no DDL or DROP of their own); the suites and their groups are listed in `SUITES` in `spec_files.py`, and a new spec module goes there.
- A query that must be refused is a spec too (`error_specs.py`, group `company_error`). Its JSON has `"error": {"kind": "type|value|unsupported", "message": "<the message, whole>"}` in place of `"result"`, and it has no CSV and no `.sql`, since no engine is sent anything. The kind says what went wrong and not the class raised (each language maps it to its own: `type` is a value of the wrong type, `value` one of the right type that is not allowed, `unsupported` a query the finder cannot answer), and the message is the same, word for word, in every language. A refusal is raised by the library as the query is built or run, never by the database: a query a database would refuse is checked by the library first, so that every engine gives the same error. Check, as each is added, whether the query should be an error at all.
- To add a spec: write the `TestExpectation(name, query)`, run `uv run datafinder_examples/tools/write_spec_files.py` (it writes the JSON, and keeps what else the JSON has), write the CSV by hand, from the values you worked out, and run the tests of each engine with `DATAFINDER_UPDATE_SQL=1` to write its `.sql` files (`uv run pytest datafinder_duckdb datafinder_clickhouse`, and `uv run pytest -m "spark or oracle or postgres" datafinder_spark datafinder_oracle datafinder_postgres` for Spark and the containers; `datafinder_examples/tests/test_recorded_sql.py` checks the SQL of every engine without a database, in the default run). Read the files: they are a record of the SQL, so a result is checked by the CSV and never by the SQL. A test fails when a query no longer matches its JSON, or a spec has no file or a file no spec.
- A query is recorded by running its lambda against a stand-in for the finder (`query_json.py`), so it must be built from calls of the finder API and not branch on a value of the query.

### Catalog readers

- Refreshing a mapping from a backend (`mapping_markdown/src/mapping_markdown/refresh_mapping.py`, the one command for every backend) reads its tables with the backend's reader (`<engine>_reader.py`, a `SqlCatalogReader` for the SQL databases and `IcebergCatalogReader` for a catalog), in the types of the specs. They are tested as the specs are, with no test written for each backend: an engine's test makes the suite's tables with the engine's DDL, reads them with its reader, writes the draft mapping from what it read, in memory, and compares its columns and types with those of the checked-in mapping markdown (`catalog_checks.py`; only the finance mapping for now, `MAPPINGS`). Nothing is saved. `catalog_runner.register` makes the tests, so an engine's `test_<engine>_catalog_reader.py` only says how to make a suite's tables and give its reader. A type a backend cannot keep as written is in `READS_BACK_AS` of `catalog_checks.py` with its reason.

## Git Workflow

- Create a branch for each feature or bug fix before changing files.
- Use a short, descriptive branch name.

## Releases

- The version is written in the pyproject of data-finder, of `datafinder_specs` and of each engine's project in `datafinder_specs_sql` (which also pins `data-finder-specs` to it), and in `uv.lock`. Set them with `uv run datafinder_examples/tools/bump_version.py X.Y.Z`; a test fails when they differ. The publish workflow builds data-finder and all of those projects.

## Coverage

- `.github/workflows/coverage.yml` runs all the tests, the Oracle and PostgreSQL container specs too, with coverage on `main` after each merge (and by hand) and uploads an HTML report as a build artifact. It is not a pull request check and blocks nothing. Locally: `uv run pytest --cov --cov-report=html` writes `htmlcov/`; the sources are in `[tool.coverage]` of `pyproject.toml`.
