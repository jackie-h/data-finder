"""Tests of finder.py."""
from datafinder.finder import display_prefix, one_step
from model.relational import Column, JoinKind, JoinOperation, JoinTreeNodeOperation, Table, Table as _OwnerTable


# --- from test_display_prefix.py
# Display names chain along the join path from the root, so a column's name says how it was reached.

_OWNER_T = _OwnerTable('t', [])


def _node(name, parent=None):
    target = Table(name.lower(), [])
    join = JoinOperation.on_keys(name, target, Column("fk", "INT", _OWNER_T), Column("id", "INT", target), JoinKind.LEFT)
    return JoinTreeNodeOperation(join, parent)


def test_a_single_hop_is_just_its_relation_name():
    assert display_prefix("Account", None) == "Account"


def test_each_hop_is_prefixed_by_the_hops_before_it():
    account = _node("Account")
    branch = _node("Branch", account)
    assert display_prefix("Branch", account) == "Account Branch"
    assert display_prefix("City", branch) == "Account Branch City"


def test_names_are_title_cased_per_hop():
    assert display_prefix("project", _node("manager")) == "Manager Project"


# --- one_step
# The same navigation written twice with the same arguments is one step. That is specced, in finance_specs
# (the_same_dated_navigation_written_twice_is_one_join) and in milestoned_union_specs. What a finder query cannot show is the
# arguments that cannot be compared, which make a step each time.

class _Owner:
    pass


def test_arguments_that_cannot_be_compared_make_a_step_each_time():
    owner = _Owner()
    assert one_step(owner, "accounts", None, None, {"names": ["a"]}, lambda: object()) is not \
        one_step(owner, "accounts", None, None, {"names": ["a"]}, lambda: object())


def test_a_date_written_as_text_and_as_a_date_is_one_step():
    import datetime
    owner = _Owner()
    first = one_step(owner, "product", "2015-08-26", None, {}, lambda: object())
    assert one_step(owner, "product", datetime.date(2015, 8, 26), None, {}, lambda: object()) is first


def test_a_date_that_is_wrong_is_left_for_the_step_to_refuse():
    made = []
    one_step(_Owner(), "product", "not a date", None, {}, lambda: made.append(1))
    assert made == [1]
