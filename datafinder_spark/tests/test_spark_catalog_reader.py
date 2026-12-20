"""The catalog reader of Spark on the tables of every suite: the tests are made by ``catalog_runner``, as the specs' are."""
import pytest

from datafinder_examples_tests import catalog_checks
from datafinder_examples_tests.catalog_runner import reader_of, register
from datafinder_spark.spark_engine import SparkEngine


def _load(spark, suite):
    for schema in catalog_checks.schemas_of(suite):  # the suites share schemas, and Spark's DDL drops only its own tables: start from none
        spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
    return reader_of(SparkEngine(spark), "spark", suite)


register(globals(), "spark", _load, fixture="spark", marks=(pytest.mark.spark,))  # not run by default: ``pytest -m spark``
