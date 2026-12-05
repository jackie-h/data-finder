"""Runs the catalog reader of a backend on the tables of every suite, as ``test_<engine>_specs.py`` runs the specs: the tests are made here, one for each suite, and
a backend's test file only says how to make a suite's tables and its reader (``register``). Each test makes the tables, reads them, writes the draft mapping from what
was read and compares it with the expected one (``catalog_drafts``)."""
from __future__ import annotations

from collections.abc import Callable
from typing import Any

import pytest

from datafinder_examples_tests import catalog_drafts


def register(namespace: dict, backend: str, load: Callable[[Any, str], Any], fixture: str | None = None, marks: tuple = ()) -> None:
    """Add to ``namespace`` (the test module's ``globals()``) a test of ``backend`` for each suite. ``load(source, suite)`` makes the suite's tables in the backend
    and returns its reader; ``source`` is the value of the pytest fixture ``fixture`` (none, if it has none). The expected draft is the engine's ``schema.md`` of the suite
    (Iceberg has none: it is made from the suite's tables)."""
    @pytest.mark.parametrize("suite", catalog_drafts.SUITE_NAMES)
    def test(suite, request):
        reader = load(request.getfixturevalue(fixture) if fixture else None, suite)
        expected = catalog_drafts.read(backend, suite) if backend in catalog_drafts.ENGINES else catalog_drafts.text(backend, suite)
        assert catalog_drafts.draft(reader.read(include_schemas=catalog_drafts.schemas_of(suite)), suite) == expected

    for mark in marks:
        test = mark(test)
    test.__name__ = test.__qualname__ = f"test_{backend}_reads_the_tables_of_each_suite"
    namespace[test.__name__] = test
