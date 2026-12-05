"""Runs the catalog reader of a backend on the tables of the suites that have a mapping to check (``catalog_checks.MAPPINGS``), as ``test_<engine>_specs.py`` runs the
specs: the tests are made here, one for each suite, and a backend's test file only says how to make a suite's tables and give its reader (``register``). Each test
makes the tables, reads them, writes the draft mapping from what was read, in memory, and compares its columns with the checked-in mapping's."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from datafinder_examples_tests import catalog_checks


def register(namespace: dict, backend: str, load: Callable[[Any, str], Any], fixture: str | None = None, marks: tuple = ()) -> None:
    """Add to ``namespace`` (the test module's ``globals()``) a test of ``backend`` for each suite. ``load(source, suite)`` makes the suite's tables in the backend
    and returns its reader; ``source`` is the value of the pytest fixture ``fixture`` (none, if it has none)."""
    @pytest.mark.parametrize("suite", sorted(catalog_checks.MAPPINGS))
    def test(suite, request):
        reader = load(request.getfixturevalue(fixture) if fixture else None, suite)
        catalog_checks.check(reader.read(include_schemas=catalog_checks.schemas_of(suite)), backend, suite)

    for mark in marks:
        test = mark(test)
    test.__name__ = test.__qualname__ = f"test_{backend}_reads_the_tables_of_each_suite"
    namespace[test.__name__] = test
