"""The SQL of every spec: what each engine sends to its database is the recorded ``<name>.<engine>.sql`` of the spec, whole.

The engines' own suites check it as they run the specs, but Oracle and PostgreSQL run in containers that the default run leaves out. The SQL needs no
database, so this checks it for every engine in the default run: it makes each query of a spec on the finders that its mapping generates, and asks the
engine's runner for the SQL it would send. With ``DATAFINDER_UPDATE_SQL=1`` the files are written from the engines instead (see ``TestExpectation``).
"""
import pytest

from datafinder import MappingRuntime, Session
from datafinder_clickhouse.clickhouse_engine import ClickHouseEngine
from datafinder_duckdb.duckdb_engine import DuckDbEngine
from datafinder_examples_tests import spec_files
from datafinder_examples_tests.finders import generated_finders, mapping_name
from datafinder_oracle.oracle_engine import OracleEngine
from datafinder_postgres.postgres_engine import PostgresEngine
from datafinder_spark.spark_engine import SparkEngine

def _runners():
    """An engine of each backend, which writes SQL and connects to nothing (each connects when a query runs)."""
    return {"duckdb": DuckDbEngine(), "spark": SparkEngine(), "oracle": OracleEngine.from_url("oracle://user:password@localhost:1521/service"),
            "postgres": PostgresEngine.from_url("postgresql://user:password@localhost/db"), "clickhouse": ClickHouseEngine()}

_GROUPS = [(suite.name, group) for suite in spec_files.SUITES for group in spec_files.groups(suite)]


def test_every_engine_has_a_runner_here():
    assert set(_runners()) == set(spec_files.ENGINES)


@pytest.mark.parametrize("suite_name, group", _GROUPS, ids=[f"{s}-{g}" for s, g in _GROUPS])
def test_the_sql_of_each_spec_is_the_recorded_sql_of_each_engine(suite_name, group):
    suite = next(s for s in spec_files.SUITES if s.name == suite_name)
    spec = spec_files.groups(suite)[group]
    problems = []
    mapping = mapping_name(spec.mapping_file)
    with generated_finders(spec.mapping_file, [spec.finder_name]) as finders:
        finder = finders[spec.finder_name]
        for expectation in spec.expectations:
            checks = expectation.checks()
            for engine, file in checks.sql_files.items():
                with Session(MappingRuntime(engine, mapping, _runners()[engine])):
                    try:
                        expectation._assert_sql(file, expectation.runner_sql(finder))
                    except AssertionError as error:
                        problems.append(f"{engine}: {error}")
    assert problems == []
