"""The catalog reader of Oracle on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are. They run in the container, as the specs
do: ``pytest -m oracle``."""
import pytest

from datafinder_examples_tests.catalog_runner import reader_of, register
from datafinder_oracle.oracle_engine import OracleEngine


def _load(oracle, suite):
    return reader_of(OracleEngine(oracle), "oracle", suite)


register(globals(), "oracle", _load, fixture="oracle", marks=(pytest.mark.oracle,))
