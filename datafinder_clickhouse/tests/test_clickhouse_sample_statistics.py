"""The deviation and variance of a sample of fewer than two values are NULL in ClickHouse as in the other engines, and not NaN, which ClickHouse gives.

The specs (``sample_std_of_an_expression_is_missing_for_a_group_of_one`` and the rest) cannot tell the two apart, since a spec reads both as a missing
value, so this runs the SQL that the dialect writes on the session."""
from datafinder import sql_for_dialect
from datafinder_clickhouse.clickhouse_dialect import ClickHouseDialect


def _row(clickhouse, sql: str) -> list[str]:
    return clickhouse.query(sql_for_dialect(sql, ClickHouseDialect), "CSV").bytes().decode().split()[0].split(",")


def test_a_sample_of_one_value_has_no_deviation_or_variance(clickhouse):
    assert _row(clickhouse, "SELECT STDDEV_SAMP(x), VAR_SAMP(x) FROM (SELECT CAST(5 AS DOUBLE) AS x) AS t") == ["\\N", "\\N"]


def test_a_sample_of_no_value_has_none(clickhouse):
    assert _row(clickhouse, "SELECT STDDEV_SAMP(x), VAR_SAMP(x) FROM (SELECT CAST(5 AS DOUBLE) AS x) AS t WHERE x > 10") == ["\\N", "\\N"]


def test_a_sample_of_two_values_has_both(clickhouse):
    assert _row(clickhouse, "SELECT STDDEV_SAMP(x), VAR_SAMP(x) FROM (SELECT CAST(1 AS DOUBLE) AS x UNION ALL SELECT CAST(3 AS DOUBLE)) AS t") == ["1.4142135623730951", "2"]


def test_the_deviation_and_variance_of_a_population_of_one_value_are_zero(clickhouse):
    assert _row(clickhouse, "SELECT STDDEV_POP(x), VAR_POP(x) FROM (SELECT CAST(5 AS DOUBLE) AS x) AS t") == ["0", "0"]
