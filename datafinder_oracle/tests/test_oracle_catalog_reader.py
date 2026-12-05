"""The catalog reader of Oracle on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. They run in the container, as the specs
do: ``pytest -m oracle``."""
import pytest

from datafinder_examples_tests import engine_ddl
from datafinder_examples_tests.catalog_runner import register
from datafinder_oracle.oracle_reader import OracleCatalogReader


def _load(oracle, suite):
    connection = oracle()
    try:
        cursor = connection.cursor()
        for statement in engine_ddl.read("oracle", suite):
            cursor.execute(statement)
    finally:
        connection.close()
    return OracleCatalogReader(oracle)


register(globals(), "oracle", _load, fixture="oracle", marks=(pytest.mark.oracle,))
