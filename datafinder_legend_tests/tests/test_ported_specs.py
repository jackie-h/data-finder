"""Runs the ported Legend tests (see legend_files.py) against the generated finders.

Each ported spec runs on the finders of its mapping, over the data of its suite (Legend's test data, as the suite's files hold it): the rows its query returns
are the rows of Legend's test (its CSV), and the SQL it writes is the SQL Legend asserts (its ``.legend.sql``), but for what its JSON names as a difference.
"""
from contextlib import ExitStack

import pytest

from datafinder_examples_tests import query_json
from datafinder_legend_tests import legend_path
from datafinder_legend_tests.finders import finders_in, generated_finders
from datafinder_legend_tests.legend_files import ported_specs, seeded_suite
from datafinder_legend_tests.results import check_ported

# the specs of a suite, and in it of a mapping, are together: a suite's data and a mapping's finders are made once
_CASES = sorted(ported_specs(), key=lambda l: (l.suite, l.spec.mapping_file))


class _World:
    """The data and the finders that the spec being run needs: made when its suite or mapping is not the last one's, and undone when the next one's is made."""

    def __init__(self) -> None:
        self.suite = self.mapping = None
        self.suite_stack, self.mapping_stack = ExitStack(), ExitStack()
        self.finders: dict[str, object] = {}

    def finder_for(self, located):
        if located.suite != self.suite:
            self.mapping_stack.close()
            self.suite_stack.close()
            self.mapping = None
            self.suite_stack.enter_context(seeded_suite(located.suite))
            self.suite = located.suite
        if located.spec.mapping_file != self.mapping:
            self.mapping_stack.close()
            folder = self.mapping_stack.enter_context(generated_finders(legend_path(located.spec.mapping_file)))
            self.finders = finders_in(folder)
            query_json.FINDERS.clear()
            query_json.FINDERS.update(self.finders)
            self.mapping = located.spec.mapping_file
        return self.finders[located.spec.finder_name]

    def close(self) -> None:
        self.mapping_stack.close()
        self.suite_stack.close()


@pytest.fixture(scope="module")
def world():
    found = _World()
    yield found
    found.close()


@pytest.mark.parametrize("located", _CASES, ids=lambda l: f"{l.suite}-{l.group}-{l.expectation.name}")
def test_ported(located, world):
    check_ported(world.finder_for(located), located)


@pytest.mark.parametrize("located", _CASES, ids=lambda l: f"{l.suite}-{l.group}-{l.expectation.name}")
def test_the_json_query_is_the_python_query(located, world):
    """The query of the JSON, run against the finder, is the query of the Python: both write the same SQL."""
    import json
    finder = world.finder_for(located)
    node = json.loads(located.path(".json").read_text(encoding="utf-8"))["query"]
    assert query_json.replay(node, finder).to_sql() == located.expectation.query(finder).to_sql()
