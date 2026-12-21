import itertools
import threading
from typing import Any, Sequence

from datafinder.view_ddl import ViewDdl
from datafinder import DataFrame, QueryRunner
from datafinder_spark.spark_sql import SparkFixes, spark_transforms
from datafinder.output import arrow_table_to_pandas, arrow_table_to_numpy, interrupt_after

import numpy as np
import pandas as pd
import pyarrow as pa
from sqlglot.dialects.spark import Spark
from sqlglot.generators.spark import SparkGenerator


class SparkViewDdl(ViewDdl):
    def literal(self, text):
        return "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"  # a backslash escapes in a Spark string, and so does the quote

    def create(self, name, select, columns, comments):
        # Spark has no COMMENT ON COLUMN for a view: the comments are in the column list of the CREATE, which then names each column
        listed = ""
        if comments:
            listed = " (" + ", ".join(self.quote(column) + (f" COMMENT {self.literal(comments[column])}" if column in comments else "")
                                      for column in columns) + ")"
        return [f"CREATE OR REPLACE VIEW {name}{listed} AS {select}"]

    def comments(self, name, comments):
        return []


class SparkDialect(Spark):
    """Spark as sqlglot writes it, changed where Spark 3.5 gives other rows than Postgres, DuckDB and the other engines (``spark_sql``)."""

    VIEW_DDL = SparkViewDdl

    class Generator(SparkFixes, SparkGenerator):
        TRANSFORMS = spark_transforms(SparkGenerator.TRANSFORMS)


_JOB_GROUPS = itertools.count(1)


_ARROW_TYPES = {
    "tinyint": pa.int8(), "smallint": pa.int16(), "int": pa.int32(), "bigint": pa.int64(), "float": pa.float32(), "double": pa.float64(),
    "string": pa.string(), "boolean": pa.bool_(), "date": pa.date32(), "timestamp_ntz": pa.timestamp("us"), "timestamp": pa.timestamp("us", tz="UTC"),
    "binary": pa.binary(),
}


def _arrow_schema(schema: Any) -> pa.Schema:
    """The Arrow schema of a Spark one, for a result that has no rows and so no batch to take it from."""
    def arrow_type(spark_type: Any) -> pa.DataType:
        name = spark_type.simpleString()
        if name.startswith("decimal("):
            precision, scale = (int(part) for part in name[len("decimal("):-1].split(","))
            return pa.decimal128(precision, scale)
        return _ARROW_TYPES.get(name, pa.string())
    return pa.schema([pa.field(field.name, arrow_type(field.dataType), nullable=field.nullable) for field in schema.fields])


def _arrow_table(frame: Any) -> pa.Table:
    """The rows of a Spark DataFrame as an Arrow Table with Spark's own types. PySpark 4 has ``toArrow``; PySpark 3.5, the last of the 3 line, has only
    the method that its ``toPandas`` is made with."""
    if hasattr(frame, "toArrow"):
        return frame.toArrow()
    batches = frame._collect_as_arrow()
    return pa.Table.from_batches(batches) if batches else _arrow_schema(frame.schema).empty_table()


def _as_declared(table: pa.Table, types: list[str]) -> pa.Table:
    """The table with the columns the finder says are DOUBLE as doubles: Spark's AVG of a DECIMAL is a decimal, where the average of a finder is a double."""
    for index, kind in enumerate(types):
        if kind == "DOUBLE" and pa.types.is_decimal(table.schema.field(index).type):
            table = table.set_column(index, table.schema.field(index).name, table.column(index).cast(pa.float64()))
    return table


def _quoted(identifier: str) -> str:
    return "`" + identifier.replace("`", "``") + "`"


def _run(session: Any, query: str, timeout_ms: int) -> pa.Table:
    """The rows of ``query``, run as a job group of its own so that a timeout can cancel the jobs Spark is running for it and not only stop waiting."""
    group = f"datafinder-{next(_JOB_GROUPS)}"
    context = session.sparkContext
    timed_out = threading.Event()

    def cancel() -> None:
        timed_out.set()
        context.cancelJobGroup(group)

    context.setJobGroup(group, query[:200], interruptOnCancel=True)
    try:
        with interrupt_after(timeout_ms, cancel):
            return _arrow_table(session.sql(query))
    except Exception as error:
        if timed_out.is_set():
            raise TimeoutError(f"Query exceeded {timeout_ms}ms timeout") from error
        raise
    finally:
        for key in ("spark.jobGroup.id", "spark.job.description", "spark.job.interruptOnCancel"):
            context.setLocalProperty(key, None)  # the next query is not in this group


class SparkEngine(QueryRunner):
    """Runs the queries on a Spark session: the one it is given (``pyspark.sql.SparkSession``, which the caller keeps and stops), or, for ``spark://``,
    the session ``SparkSession.Builder().getOrCreate()`` gives when the first query runs. It stops no session: Spark's own is shared by the program."""

    dialect = SparkDialect

    def __init__(self, session: Any = None):
        self._given = session

    @classmethod
    def from_url(cls, url: str) -> 'SparkEngine':
        return cls()

    @property
    def session(self) -> Any:
        if self._given is None:
            from pyspark.sql import SparkSession
            self._given = SparkSession.Builder().getOrCreate()
        return self._given

    def run(self, query: str, timeout_ms: int, types: Sequence[str] = ()) -> DataFrame:
        return SparkOutput(_as_declared(_run(self.session, query, timeout_ms), list(types)))

    def quoted(self, identifier: str) -> str:
        return _quoted(identifier)

    def execute_ddl(self, statements: list[str]) -> None:
        for statement in statements:
            self.session.sql(statement)

    def catalog_reader(self):
        """A catalog reader of the tables of this engine's session."""
        from datafinder_spark.spark_reader import SparkCatalogReader
        return SparkCatalogReader(self.session)


class SparkOutput(DataFrame):
    """Wraps the rows of a query that Spark has run, as the PyArrow Table it gave, so that its own types are kept: to_pandas() and to_numpy() each
    convert it independently using Arrow-backed nullable dtypes, as the other engines' outputs do."""

    def __init__(self, table: pa.Table):
        self._table = table

    def to_pandas(self) -> pd.DataFrame:
        return arrow_table_to_pandas(self._table)

    def to_numpy(self) -> np.ndarray:
        return arrow_table_to_numpy(self._table)
