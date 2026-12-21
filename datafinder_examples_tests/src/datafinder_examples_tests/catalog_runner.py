"""Runs the catalog reader of a backend on the tables of the suites that have a mapping to check (``catalog_checks.MAPPINGS``), as ``test_<engine>_specs.py`` runs the
specs: the tests are made here, one for each suite, and a backend's test file only says how to make a suite's tables and give its reader (``register``). Each test
makes the tables, reads them, writes the draft mapping from what was read, in memory, and compares its columns with the checked-in mapping's.

The reader is the one the finders' own route gives: a ``MappingRuntime`` of the backend's URL (or its runner), whose engine makes the tables (``execute_ddl``) and
gives the reader (``catalog_reader``), so that what is read is what a query would run on (``reader_of``)."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from datafinder import MappingRuntime
from datafinder_examples_tests import catalog_checks, engine_ddl

_OPENED: list[MappingRuntime] = []


def reader_of(connection: Any, backend: str, suite: str) -> Any:
    """Make the tables of the suite on the backend and give the reader of its catalog, both through the engine of a runtime: ``connection`` is the URL of the
    database, or the runner that a test has already made. The runtime is closed at the end of the test (``register``)."""
    runtime = MappingRuntime(backend, "Catalog Check", connection)
    _OPENED.append(runtime)
    engine = runtime.only_runner()
    engine.execute_ddl(engine_ddl.read(backend, suite))
    return engine.catalog_reader()


def _close_runtimes() -> None:
    while _OPENED:
        _OPENED.pop().close()


def register(namespace: dict, backend: str, load: Callable[[Any, str], Any], fixture: str | None = None, marks: tuple = (), label: str | None = None) -> None:
    """Add to ``namespace`` (the test module's ``globals()``) a test of ``backend`` for each suite. ``load(source, suite)`` makes the suite's tables in the backend
    and returns its reader; ``source`` is the value of the pytest fixture ``fixture`` (none, if it has none). ``label`` names the test when a backend has more than
    one (the engine of a server and one in the process)."""
    @pytest.mark.parametrize("suite", sorted(catalog_checks.MAPPINGS))
    def test(suite, request):
        try:
            reader = load(request.getfixturevalue(fixture) if fixture else None, suite)
            catalog_checks.check(reader.read(include_schemas=catalog_checks.schemas_of(suite)), backend, suite)
        finally:
            _close_runtimes()

    for mark in marks:
        test = mark(test)
    test.__name__ = test.__qualname__ = f"test_{label or backend}_reads_the_tables_of_each_suite"
    namespace[test.__name__] = test
