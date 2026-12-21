from __future__ import annotations

import decimal
import math
import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

import numpy as np
import pandas as pd
import pytest
from numpy.testing import assert_array_equal

from datafinder import only_runner
from datafinder_examples_tests.sql_compare import normalize_sql, sql_equivalent
from model.view import View


def _normalize_missing(values: np.ndarray) -> np.ndarray:
    """Normalize any missing-value marker (None, NaN, pd.NA, NaT, ...) to None.

    assert_array_equal raises TypeError on pd.NA ("boolean value of NA is ambiguous") even
    when both sides agree, since it isn't a plain Python/numpy scalar. Specs may reasonably
    write expected_result with None/np.nan while the actual nullable-dtype output uses
    pd.NA (or vice versa) — normalize both sides the same way so a real mismatch is still
    caught but the missing-value spelling doesn't matter.
    """
    flat = [None if pd.isna(v) else v for v in np.asarray(values, dtype=object).ravel()]
    return np.array(flat, dtype=object).reshape(np.asarray(values, dtype=object).shape)


def _assert_rows_close(actual: np.ndarray, expected: np.ndarray, name: str) -> None:
    """Rows equal, except that two floats are equal when they agree to a relative 1e-9: the last digits of an aggregate
    depend on the order the rows were added in, which is not defined."""
    assert actual.shape == expected.shape, f"[{name}] Result shape mismatch: {actual.shape} actual, {expected.shape} expected"
    for index in np.ndindex(actual.shape):
        a, e = actual[index], expected[index]
        numbers = (float, decimal.Decimal)
        if isinstance(a, numbers) and isinstance(e, numbers) and (isinstance(a, float) or isinstance(e, float)):
            # an engine gives a decimal where another gives a double (the square root of a decimal): they are equal when they agree to 1e-9
            assert math.isclose(float(a), float(e), rel_tol=1e-9, abs_tol=1e-9), f"[{name}] Result mismatch at {index}: {a!r} actual, {e!r} expected"
        else:
            assert a == e, f"[{name}] Result mismatch at {index}: {a!r} actual, {e!r} expected"


def _sql_of(result: Any, comments: bool = False) -> str:
    """The SQL the registered runner sends for the result (that backend's spelling of it), or the generic SQL when the runner has no spelling of its own.
    For a view it is each statement the runner runs to create it, one to a line."""
    if isinstance(result, View):
        return "\n".join(only_runner().ddl(result, comments))
    try:
        return result.runner_sql()
    except (NotImplementedError, AttributeError):
        return result.to_sql()


def _rows_of(result: Any, checks: "Checks") -> Any:
    """The rows of the result. A view is created on the registered runner (replacing the view of that name) and then read, ordered as the spec says: a
    query reads nothing it has not made, and a view is made by the runner, and not by reading it."""
    if isinstance(result, View):
        runner = only_runner()
        runner.create_or_replace(result, checks.comments)
        return runner.select_view(result, checks.order_by)
    return result


# The kinds of error a spec can expect, by what went wrong and not by the name of a class (each language maps them to its own errors): a value of the wrong
# type for what it is used as, a value of the right type that is not allowed (out of range, empty, repeated, a name that is not there), and a
# query that the database or the finder cannot answer.
ERROR_KINDS: dict[str, type[Exception]] = {"type": TypeError, "value": ValueError, "unsupported": NotImplementedError}


@dataclass
class Checks:
    """What a query must give: its columns and rows, and the SQL it writes. A spec written as files has them in its files (spec_files.checks)."""

    columns: list[str]
    rows: np.ndarray
    # The files of the full SQL a backend must write, keyed by backend name (e.g. "duckdb").
    sql_files: dict[str, Path] = field(default_factory=dict)
    # Keyed by backend name: a fragment the SQL must contain, and a fragment (e.g. "JOIN", to assert join elision) it must NOT contain.
    sql_contains: dict[str, str] = field(default_factory=dict)
    sql_not_contains: dict[str, str] = field(default_factory=dict)
    # Keyed by backend name: the reason the expectation does not apply to that backend. The run is skipped.
    skip: dict[str, str] = field(default_factory=dict)
    # Compare floats to a relative 1e-9, not exactly: for an aggregate whose last digits depend on the order of the rows.
    approximate: bool = False
    # The error the query must raise, instead of rows: ``{"kind": "type" | "value" | "unsupported", "message": "its message"}``. Then columns and rows are empty.
    error: dict[str, str] | None = None
    # For a query that is a view: the columns its rows are read back in the order of (a view has no order), and whether its columns are commented.
    order_by: list[str] | None = None
    comments: bool = False


@dataclass
class TestExpectation:
    """A backend-agnostic query.

    A spec that is written as files (a suite of ``spec_files.SUITES``) is only the name and the query: its expected columns and rows
    are the CSV of the spec, its full SQL the ``.sql`` files, and its skips and tolerance the JSON, all in datafinder_specs. A spec that is
    not written as files carries them as the fields below.
    """

    name: str
    query: Callable  # (finder) -> FinderResult
    expected_columns: list[str] | None = None
    expected_result: np.ndarray | None = None
    # Keyed by backend name (e.g. "duckdb"). Omit to skip SQL check for that backend.
    expected_sql: dict[str, str] = field(default_factory=dict)
    # Keyed by backend name — fragment that must NOT appear (e.g. "JOIN", to assert join elision).
    unexpected_sql: dict[str, str] = field(default_factory=dict)
    # Keyed by backend name — reason the expectation does not apply to that backend. The run is skipped.
    skip_backends: dict[str, str] = field(default_factory=dict)
    # Compare floats to a relative 1e-9, not exactly: for an aggregate whose last digits depend on the order of the rows.
    approximate: bool = False
    # The type of each column, in the names of the model, when the values the spec expects do not say it (a column with no value).
    expected_types: list[str] | None = None
    # Keyed by backend name — SQL that must be structurally equivalent to the actual SQL: table aliases, output
    # column names, identifier quoting/case and the default schema are ignored (see sql_compare).
    equivalent_sql: dict[str, str] = field(default_factory=dict)
    # Keyed by backend name — a real difference from the expectation that is understood but not yet fixed. The
    # checks still run: they are expected to fail (reported as xfail) and a pass is an error, so the entry is
    # removed as soon as the gap is closed.
    known_gaps: dict[str, str] = field(default_factory=dict)
    # Where the expectation came from, e.g. the legend-engine test file and function it was ported from. An expectation with a source carries
    # what it expects itself, and with no columns and rows it is a SQL-only one: the query is built and its SQL checked, but not executed.
    source: str = ""
    # For a query that is a view, as in Checks, when the spec is not written as files.
    order_by: list[str] | None = None
    comments: bool = False

    def checks(self) -> Checks:
        if (self.expected_columns is None or self.expected_result is None) and not self.source:
            from datafinder_examples_tests import spec_files
            return spec_files.checks(self)
        return Checks(self.expected_columns or [], self.expected_result if self.expected_result is not None else np.empty((0, 0)),
                      sql_contains=self.expected_sql, sql_not_contains=self.unexpected_sql,
                      skip=self.skip_backends, approximate=self.approximate, order_by=self.order_by, comments=self.comments)

    def runner_sql(self, finder: Any) -> str:
        """The SQL the registered runner sends for the query, in its spelling: for a view, each statement that creates it, one to a line."""
        return _sql_of(self.query(finder), self.checks().comments)

    def run(self, finder: Any, backend: str | None = None) -> None:
        checks = self.checks()
        if backend and backend in checks.skip:
            pytest.skip(checks.skip[backend])
        if backend and backend in self.known_gaps:
            try:
                self._check(finder, backend)
            except Exception:
                pytest.xfail(self.known_gaps[backend])
            pytest.fail(f"[{self.name}] now passes: remove its known_gaps entry ({self.known_gaps[backend]})")
        self._check(finder, backend)

    def _check(self, finder: Any, backend: str | None) -> None:
        checks = self.checks()
        if checks.error is not None:
            self._assert_error(finder, checks.error)
            return
        result = self.query(finder)
        if backend and (backend in checks.sql_files or backend in checks.sql_contains or backend in checks.sql_not_contains
                        or backend in self.equivalent_sql):
            actual_sql = _sql_of(result, checks.comments)
            if backend in self.equivalent_sql:
                expected = self.equivalent_sql[backend]
                generic_sql = result.to_sql()
                assert sql_equivalent(generic_sql, expected), (
                    f"[{self.name}] SQL not equivalent.\n"
                    f"Expected: {expected}\n  normalized: {normalize_sql(expected)}\n"
                    f"Actual:   {generic_sql}\n  normalized: {normalize_sql(generic_sql)}"
                )
            if backend in checks.sql_files:
                self._assert_sql(checks.sql_files[backend], actual_sql)
            if backend in checks.sql_contains:
                fragment = checks.sql_contains[backend]
                assert fragment in actual_sql, (
                    f"[{self.name}] SQL fragment not found.\n"
                    f"Expected fragment: {fragment}\n"
                    f"Actual SQL: {actual_sql}"
                )
            if backend in checks.sql_not_contains:
                fragment = checks.sql_not_contains[backend]
                assert fragment not in actual_sql, (
                    f"[{self.name}] Unexpected SQL fragment found.\n"
                    f"Unwanted fragment: {fragment}\n"
                    f"Actual SQL: {actual_sql}"
                )
        if self.expected_result is None and self.source:
            return
        df = _rows_of(result, checks).to_pandas()
        assert list(df.columns) == checks.columns, (
            f"[{self.name}] Column mismatch.\n"
            f"Expected: {checks.columns}\n"
            f"Actual:   {list(df.columns)}"
        )
        if checks.approximate:
            _assert_rows_close(_normalize_missing(df.values), _normalize_missing(checks.rows), self.name)
            return
        assert_array_equal(
            _normalize_missing(df.values),
            _normalize_missing(checks.rows),
            err_msg=f"[{self.name}] Result mismatch",
        )

    def _assert_error(self, finder: Any, error: dict[str, str]) -> None:
        """The query raises the error of the kind the spec says, whose message is the one it gives, whole: whether the query is refused as it is made, or as it is run."""
        kind = ERROR_KINDS[error["kind"]]
        with pytest.raises(kind) as raised:
            _rows_of(self.query(finder), self.checks()).to_pandas()
        assert str(raised.value) == error["message"], (
            f"[{self.name}] The error has another message.\nExpected: {error['message']}\nActual: {type(raised.value).__name__}: {raised.value}"
        )

    def _assert_sql(self, expected_file: Path, actual_sql: str) -> None:
        """The SQL the engine writes is the file, whole. With ``DATAFINDER_UPDATE_SQL=1`` the file is written from the engine instead, to be read
        and committed like any change: it is a record of the SQL, so its result is checked by the CSV, never by the SQL."""
        if os.environ.get("DATAFINDER_UPDATE_SQL"):
            expected_file.parent.mkdir(parents=True, exist_ok=True)
            expected_file.write_text(actual_sql.strip() + "\n", encoding="utf-8")
            return
        assert expected_file.is_file(), f"[{self.name}] {expected_file} is missing: run with DATAFINDER_UPDATE_SQL=1 to write it"
        expected = expected_file.read_text(encoding="utf-8").strip()
        assert actual_sql.strip() == expected, (
            f"[{self.name}] SQL differs from {expected_file.name}.\n"
            f"Expected: {expected}\n"
            f"Actual SQL: {actual_sql.strip()}"
        )


@dataclass
class FinderSpec:
    """Groups expectations for a single finder class."""

    finder_name: str
    mapping_file: str
    expectations: list[TestExpectation]
