"""The SQL of the TPC-BiH report, translated for DuckDB, returns the rows the report expects: each case is as the report asks it. The specs that run the
same queries through the finder are run by ``test_duckdb_specs.py``."""
import duckdb
import pytest

from datafinder_examples_tests.tpch_bih_cases import CASES
from datafinder_examples_tests.tpch_bih_data import csv_dir
from datafinder_examples_tests.tpch_bih_db import load as load_tables


@pytest.fixture(scope="module")
def sql_connection():
    connection = duckdb.connect()
    load_tables(connection, csv_dir())
    yield connection
    connection.close()


@pytest.mark.parametrize("case", [pytest.param(case, id=case.id) for case in CASES.values()])
def test_tpch_bih_sql(case, sql_connection):
    """The report's SQL, translated for DuckDB, returns the expected rows: the case is as the report asks it."""
    case.check(case.run_sql(sql_connection))
