"""Tests of finder.py."""
from datafinder.finder import display_prefix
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
