"""The catalog reader of Spark, on the suites' tables: the shared checks of ``catalog_reader_checks``, as every backend has them. Spark has no primary keys,
and keeps the case of a column but not of a table."""
import pytest

from datafinder_examples_tests import catalog_reader_checks as checks, engine_ddl
from datafinder_spark.spark_reader import SparkCatalogReader


@pytest.mark.parametrize("suite", checks.SUITE_NAMES)
def test_reads_the_tables_of_the_suite(spark, suite):
    for schema in checks.schemas_of(suite):  # the suites share schemas, and Spark's DDL drops only its own tables: start from none
        spark.sql(f"DROP DATABASE IF EXISTS {schema} CASCADE")
    for statement in engine_ddl.read("spark", suite):
        spark.sql(statement)
    repository = SparkCatalogReader(spark).read(include_schemas=checks.schemas_of(suite))
    checks.check_tables(repository, suite, "spark", fold_case=True)
    checks.check_mapping_refresh(repository, suite, fold_case=True)
