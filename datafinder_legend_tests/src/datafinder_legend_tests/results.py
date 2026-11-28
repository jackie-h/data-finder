"""Compare what a ported spec's query returns with what Legend's test gives: its rows (the CSV of the spec) and its SQL (the ``.legend.sql``)."""
from __future__ import annotations

import datetime
import decimal
from typing import Any

import numpy as np
import pandas as pd
import pytest
from sqlglot import exp

from datafinder_examples_tests.spec import TestExpectation
from datafinder_examples_tests.sql_compare import parse

from datafinder_legend_tests.gaps import checkable, gap_is_only
from datafinder_legend_tests.legend import BACKEND, NULL_ORDER, ROWS
from datafinder_legend_tests.legend_files import Files, Located, expectation_of, files


def _canonical(value: Any) -> Any:
    """One spelling per value, so rows from different engines compare: missing is None, dates are datetimes."""
    if value is None or value is pd.NaT or (not isinstance(value, (str, bytes)) and pd.isna(value)):
        return None
    if isinstance(value, pd.Timestamp):
        return value.to_pydatetime()
    if isinstance(value, datetime.date) and not isinstance(value, datetime.datetime):
        return datetime.datetime.combine(value, datetime.time.min)
    if isinstance(value, np.generic):  # numpy scalar
        return _canonical(value.item())
    if isinstance(value, (int, float, decimal.Decimal)) and not isinstance(value, bool):  # an integer, a decimal and a float are one number
        return round(float(value), 9)
    return value


def canonical_rows(rows) -> list[tuple]:
    """The rows with each value in one canonical spelling, in the order given."""
    return [tuple(_canonical(v) for v in row) for row in rows]


def as_set_of_rows(rows: list[tuple]) -> list[tuple]:
    """The rows as an order-independent list."""
    return sorted(rows, key=repr)


def _sort_key_positions(legend_sql: str) -> list[int] | None:
    """Positions in the select list of Legend's ORDER BY expressions, or None if there is no ORDER BY or one of its
    expressions is not a selected column (so the order cannot be compared by column position)."""
    select = parse(legend_sql)
    order = select.args.get("order")
    if order is None:
        return None
    selected = [e.this if isinstance(e, exp.Alias) else e for e in select.expressions]
    aliases = [e.alias.lower() if isinstance(e, exp.Alias) else None for e in select.expressions]
    positions = []
    for ordered in order.expressions:
        key = ordered.this
        found = next((i for i, (e, alias) in enumerate(zip(selected, aliases))
                      if (alias is not None and isinstance(key, exp.Column) and not key.table and key.name.lower() == alias)
                      or e == key), None)
        if found is None:
            return None
        positions.append(found)
    return positions


def our_rows(finder: Any, expectation: TestExpectation) -> list[tuple]:
    """Our rows, in the order our query returns them."""
    df = expectation.query(finder).to_pandas()
    return canonical_rows(df.itertuples(index=False, name=None))


def check_ported(finder: Any, located: Located) -> None:
    """One ported Legend test: our rows are the rows Legend's test gives (its CSV), then our SQL is the SQL Legend asserts (its ``.legend.sql``).

    The rows are checked first, then the SQL, ignoring what only names or groups (see sql_compare). A difference that a ``known_gaps`` entry of its JSON
    names is expected: ``ROWS`` for the rows and ``BACKEND`` for the SQL, which must differ by no more than the gap says where the gap can be checked (gaps.py).
    The test is then an expected failure, and a gap whose check passes is an error, so it is removed as soon as it is closed.
    """
    spec_files = files(located)
    expectation = expectation_of(located, spec_files)
    expected_failures: list[str] = []

    rows_gap = expectation.known_gaps.get(ROWS)
    null_gap = expectation.known_gaps.get(NULL_ORDER)
    try:
        _assert_same_rows(spec_files, finder, expectation, null_gap)
    except AssertionError:
        if rows_gap is None:
            raise
        expected_failures.append(rows_gap)
    else:
        if rows_gap is not None:
            pytest.fail(f"[{expectation.name}] now returns Legend's rows: remove its {ROWS} known_gaps entry ({rows_gap})")

    sql_gap = expectation.known_gaps.get(BACKEND)
    try:
        expectation._check(finder, BACKEND)
    except Exception:
        if sql_gap is None:
            raise
        if checkable(sql_gap):
            actual = expectation.query(finder).to_sql()
            expected = expectation.equivalent_sql[BACKEND]
            assert gap_is_only(sql_gap, actual, expected), (
                f"[{expectation.name}] differs from Legend by more than: {sql_gap}\nActual: {actual}\nExpected: {expected}")
        expected_failures.append(sql_gap)
    else:
        if sql_gap is not None:
            pytest.fail(f"[{expectation.name}] now passes: remove its known_gaps entry ({sql_gap})")

    if expected_failures:
        pytest.xfail("; ".join(expected_failures))


def _assert_same_rows(spec_files: Files, finder: Any, expectation: TestExpectation, null_gap: str | None) -> None:
    """The rows are the same rows, and in the order of Legend's ORDER BY. With ``null_gap`` (the ``NULL_ORDER`` known gap) only where a missing value sorts
    is allowed to differ; if the order is then Legend's exactly, the gap is not needed."""
    legend_sql = spec_files.legend_sql
    expected = canonical_rows(spec_files.rows)
    actual = our_rows(finder, expectation)
    if actual and expected and len(expected[0]) > len(actual[0]):
        # Legend selects the key columns of a class after its properties, when the whole class is fetched
        expected = [row[:len(actual[0])] for row in expected]
    context = (f"[{expectation.name}] rows differ from Legend's.\n"
               f"Legend SQL: {legend_sql}\nLegend rows ({len(expected)}): {expected}\nOur rows ({len(actual)}): {actual}")
    assert as_set_of_rows(actual) == as_set_of_rows(expected), context
    keys = _sort_key_positions(legend_sql)
    if not keys:
        assert null_gap is None, f"[{expectation.name}] has no order to differ in: remove its {NULL_ORDER} known_gaps entry ({null_gap})"
        return
    def keyed(rows: list[tuple], without_missing: bool) -> list[tuple]:
        found = [tuple(row[i] for i in keys) for row in rows]
        return [key for key in found if None not in key] if without_missing else found
    same = keyed(actual, False) == keyed(expected, False)
    if null_gap is None:
        assert same, context + f"\nThe rows are not in the same order of columns {keys}."
        return
    assert not same, f"[{expectation.name}] is now in Legend's order: remove its {NULL_ORDER} known_gaps entry ({null_gap})"
    assert keyed(actual, True) == keyed(expected, True), context + f"\nThe rows are not in the same order of columns {keys}, apart from the missing values."
