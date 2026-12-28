"""What the Spark engine does that no finder spec shows: it cancels a query that times out, and it gives the types Spark gave. What a query gives is in the shared specs, which test_specs_*.py run against Spark."""
import datetime
import time

import pytest

from datafinder import build_query_specification
from datafinder_spark.spark_engine import SparkEngine, _arrow_table
from model.relational import NoOperation, Table

_OWNER = Table("t", [])


def test_a_query_that_times_out_is_cancelled_on_spark(spark, monkeypatch):
    # a sleep in the JVM: no Python worker, which PySpark 3.5 cannot start on Python 3.14
    monkeypatch.setattr(SparkEngine, "sql", lambda *args, **kwargs: "SELECT reflect('java.lang.Thread', 'sleep', 30000L) FROM range(2)")
    started = time.monotonic()
    with pytest.raises(TimeoutError, match="500ms"):
        SparkEngine(spark).select(build_query_specification(datetime.date(2024, 1, 1), datetime.datetime(2024, 1, 1), [], _OWNER, NoOperation()), timeout_ms=500)
    assert time.monotonic() - started < 20  # not the 30 seconds that the query would take
    assert [tuple(row) for row in spark.sql("SELECT 1").collect()] == [(1,)]  # the session is as it was: the next query is not cancelled


def test_the_rows_are_an_arrow_table_of_the_types_spark_gave(spark):
    table = _arrow_table(spark.sql("SELECT CAST(NULL AS INT) AS a, 2L AS b, TIMESTAMP '2024-03-10 08:00:00' AS t, DATE '2024-03-10' AS d, "
                                   "CAST(3 AS DECIMAL(10,2)) AS dec, 'z' AS s"))
    assert [str(field.type) for field in table.schema] == ["int32", "int64", "timestamp[us]", "date32[day]", "decimal128(10, 2)", "string"]
    assert table.to_pylist()[0]["a"] is None  # a missing integer is missing, and not a float NaN


def test_a_result_with_no_rows_has_the_types_of_its_columns(spark):
    table = _arrow_table(spark.sql("SELECT 2L AS b, 'z' AS s, DATE '2024-03-10' AS d WHERE 1 = 0"))
    assert table.num_rows == 0 and [str(field.type) for field in table.schema] == ["int64", "string", "date32[day]"]


def test_a_spark_url_makes_an_engine_that_has_no_session_until_a_query_runs():
    from datafinder.session import runner_from
    from datafinder_spark.spark_engine import SparkEngine
    engine = runner_from("spark://")
    assert isinstance(engine, SparkEngine) and engine._given is None


def test_an_engine_closes_no_session_it_was_given(spark):
    from datafinder_spark.spark_engine import SparkEngine
    SparkEngine(spark).close()
    assert [tuple(row) for row in spark.sql("SELECT 1").collect()] == [(1,)]
