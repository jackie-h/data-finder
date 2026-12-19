"""Runs every spec suite of data-finder-specs against DuckDB, as the other engines run them: each suite's tables are loaded from its schema.sql and CSVs,
and the finders of the mapping of each group are generated. A spec that does not apply to DuckDB says so in the ``skip`` of its JSON."""
import random

import pytest

from datafinder_examples_tests import spec_files
from datafinder_examples_tests.finance_specs import (
    TRADE_EXISTS_FINDER_SPECS, TRADE_FINDER_SPECS, TRADE_IS_NONE_FINDER_SPECS, TRADE_MULTI_HOP_FINDER_SPECS, TRADE_OR_FINDER_SPECS,
    TRADE_TO_MANY_EXISTS_FINDER_SPECS,
)
from duckdb_harness import finders_of


def _scenarios():
    """(suite, mapping, [(group, FinderSpec)]) for each set of tables and mapping the specs read."""
    found: dict[tuple[str, str], list] = {}
    for suite in spec_files.SUITES:
        for group, spec in spec_files.groups(suite).items():
            found.setdefault((suite.name, spec.mapping_file), []).append((group, spec))
    return [(suite, mapping, specs) for (suite, mapping), specs in found.items()]


def _register(suite: str, mapping: str, specs: list) -> None:
    name = f"{suite}_{mapping.removesuffix('.md')}"

    @pytest.fixture(scope="module", name=f"{name}_finders")
    def finders():
        with finders_of(mapping, suite, sorted({spec.finder_name for _, spec in specs})) as found:
            yield found

    cases = [pytest.param(spec, expectation, id=f"{group}-{expectation.name}") for group, spec in specs for expectation in spec.expectations]

    @pytest.mark.parametrize("spec,expectation", cases)
    def test(spec, expectation, request):
        expectation.run(request.getfixturevalue(f"{name}_finders")[spec.finder_name], backend="duckdb")

    test.__name__ = test.__qualname__ = f"test_{name}"
    globals()[f"{name}_finders"] = finders
    globals()[test.__name__] = test


for _suite, _mapping, _specs in _scenarios():
    _register(_suite, _mapping, _specs)


# Related finders, and the join nodes under them, are shared between queries. A query that is missing a join condition can pass only because an
# earlier query left its condition on a shared node, so each spec must also pass when it runs in a different order.
_TRADE_EXPECTATIONS = [
    *TRADE_FINDER_SPECS.expectations,
    *TRADE_MULTI_HOP_FINDER_SPECS.expectations,
    *TRADE_EXISTS_FINDER_SPECS.expectations,
    *TRADE_OR_FINDER_SPECS.expectations,
    *TRADE_IS_NONE_FINDER_SPECS.expectations,
    *TRADE_TO_MANY_EXISTS_FINDER_SPECS.expectations,
]


@pytest.fixture(scope="module")
def trade_finder():
    with finders_of(TRADE_FINDER_SPECS.mapping_file, "finance", ["TradeFinder"]) as found:
        yield found["TradeFinder"]


def _shuffled(seed):
    order = list(_TRADE_EXPECTATIONS)
    random.Random(seed).shuffle(order)
    return order


@pytest.mark.parametrize(
    "order",
    [list(reversed(_TRADE_EXPECTATIONS)), _shuffled(1), _shuffled(2), _shuffled(3)],
    ids=["reversed", "shuffled-1", "shuffled-2", "shuffled-3"],
)
def test_trade_specs_do_not_depend_on_order(order, trade_finder):
    for expectation in order:
        expectation.run(trade_finder, backend="duckdb")


def test_trade_specs_pass_when_each_query_is_rendered_after_the_next_is_built(trade_finder):
    """Build every query before running any of them, so none can rely on a condition left by the one before."""
    queries = [(expectation, expectation.query(trade_finder)) for expectation in _TRADE_EXPECTATIONS]
    for expectation, result in reversed(queries):
        result.to_sql()
        df = result.to_pandas()
        assert list(df.columns) == expectation.checks().columns, expectation.name
