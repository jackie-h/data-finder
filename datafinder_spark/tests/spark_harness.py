"""Loads the example data into Spark and gives the finder of a mapping that reads it, so that the shared specs run against Spark as they run against DuckDB."""
import contextlib
import re

from pyspark.sql.functions import col, from_json

from datafinder import MappingRuntime, Session
from datafinder_examples import example_path
from datafinder_examples_tests.finders import generated_finders, mapping_name
from datafinder_examples_tests import engine_ddl, suite_data
from datafinder_spark.spark_engine import SparkEngine


_VECTOR = re.compile(r"\b(\w+)\s+VECTOR\(\d+\)", re.IGNORECASE)


def _spark_columns(columns: str) -> str:
    """The columns as Spark's DDL spells them: a VARCHAR is a STRING there, and a VECTOR is read as the text of its CSV, to be made an array."""
    return re.sub(r"\bVARCHAR(\(\d+\))?", "STRING", _VECTOR.sub(r"\1 STRING", columns), flags=re.IGNORECASE)


def load_tables(spark, suite: str) -> None:
    """Each table is made afresh in its schema with the statements of the engine's ``schema.sql`` of the suite, and loaded from the rows of its CSV (none, for a
    table with none)."""
    for statement in engine_ddl.read("spark", suite):
        spark.sql(statement)
    for table in suite_data.tables(suite):
        if table.csv is not None:
            rows = spark.read.csv(str(example_path(table.csv)), header=True, schema=_spark_columns(table.columns))
            for vector in _VECTOR.findall(table.columns):  # the text ``[0.5,0.25]`` is an array of floats
                rows = rows.withColumn(vector, from_json(col(vector), "array<float>"))
            rows.write.mode("append").insertInto(table.name)


@contextlib.contextmanager
def finders_of(spark, mapping_file: str, suite: str, class_names: list[str]):
    """The finders ``class_names`` that the mapping generates, by name, over Spark with the tables of the suite loaded."""
    with generated_finders(mapping_file, class_names) as found:
        load_tables(spark, suite)
        with Session(MappingRuntime("spark", mapping_name(mapping_file), SparkEngine(spark))):
            yield found
