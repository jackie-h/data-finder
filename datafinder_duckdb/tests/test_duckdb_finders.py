"""Tests of the finders the generator writes that no query can show: the properties a finder has, and how it caches the joins it gives. The specs of the
same mappings are run by ``test_duckdb_specs.py``."""
import inspect

import pytest

from duckdb_harness import finders_of


@pytest.fixture(scope="module")
def record_finder():
    with finders_of("diamond_mapping.md", "diamond", ["RecordFinder"]) as found:
        yield found["RecordFinder"]


@pytest.fixture(scope="module")
def employee_finder():
    with finders_of("orgchart_inheritance_mapping.md", "orgchart_inheritance", ["EmployeeFinder"]) as found:
        yield found["EmployeeFinder"]


# --- diamond inheritance: the properties of each parent are there, once ---

@pytest.mark.parametrize("accessor", ["id_", "created_at", "updated_at", "version", "record_name"])
def test_a_property_of_a_parent_in_a_diamond_is_there(record_finder, accessor):
    assert getattr(record_finder, accessor)() is not None


def test_no_duplicate_id_accessor(record_finder):
    members = [name for name, _ in inspect.getmembers(record_finder) if name == "id_"]
    assert len(members) == 1


# --- inheritance: the properties inherited from Person and Contactable ---

@pytest.mark.parametrize("accessor", ["id_", "first_name", "last_name", "email", "department", "manager"])
def test_a_property_inherited_by_an_employee_is_there(employee_finder, accessor):
    assert getattr(employee_finder, accessor)() is not None


# --- errors and caching ---

def test_invalid_join_kwarg_raises(employee_finder):
    ef = employee_finder
    with pytest.raises(ValueError, match="Unknown property 'bogus'"):
        ef.find_all([ef.first_name(), ef.projects(bogus="x").name()]).to_pandas()


def test_unfiltered_join_result_is_cached(employee_finder):
    assert employee_finder.projects() is employee_finder.projects()


def test_filtered_join_result_is_not_cached(employee_finder):
    assert employee_finder.projects(code="ALPHA") is not employee_finder.projects()


def test_one_way_association_has_no_accessor_back():
    """TradeInstrument names no target property, so the instrument gets no way back to its trades."""
    with finders_of("finance_mapping.md", "finance", ["TradeFinder", "InstrumentFinder"]) as found:
        assert hasattr(found["TradeFinder"], "instrument")
        assert not hasattr(found["InstrumentFinder"], "trades")
