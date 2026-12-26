"""Tests of relational.py: tables, relations, joins, queries and milestoning schemes."""
import pytest

from model.query_sets import union_alias
from model.relational import (
    Alias,
    Column,
    Column as _JoinColumn,
    ComparisonOperation,
    ComparisonOperator,
    Database,
    DataCatalog,
    JoinKind,
    JoinOperation,
    LogicalOperation,
    LogicalOperator,
    MilestoningScheme,
    NamedRelation,
    NoOperation,
    OrderedQuerySpecification,
    query_of,
    QueryExpression,
    QuerySpecification,
    Relation,
    RelationalOperationElement,
    Schema,
    Table,
    Table as _JoinTable,
    Table as _OwnerTable,
    TableAlias,
    TableAlias as _JoinAlias,
    UnionOperation,
)
from model.sql_query import parse_query
from model.view import View


# --- from test_relational.py

class TestDatabase:

    def test_schema_registered_in_repository(self):
        repo = Database("finance_db", "jdbc:duckdb://finance.db")
        schema = Schema("trading", repo)
        assert schema in repo.schemas

    def test_multiple_schemas_registered(self):
        repo = Database("finance_db")
        s1 = Schema("trading", repo)
        s2 = Schema("ref_data", repo)
        assert s1 in repo.schemas
        assert s2 in repo.schemas

    def test_schemas_order_preserved(self):
        repo = Database("finance_db")
        s1 = Schema("trading", repo)
        s2 = Schema("ref_data", repo)
        assert repo.schemas == [s1, s2]

    def test_empty_repository_has_no_schemas(self):
        repo = Database("empty_db")
        assert repo.schemas == []

    def test_none_repository_does_not_raise(self):
        schema = Schema("orphan", None)
        assert schema.datastore is None

    def test_repository_location(self):
        repo = Database("finance_db", "jdbc:duckdb://finance.db")
        assert repo.location == "jdbc:duckdb://finance.db"

    def test_schema_holds_repository_reference(self):
        repo = Database("finance_db")
        schema = Schema("trading", repo)
        assert schema.datastore is repo


class TestDataCatalog:

    def test_datacatalog_name(self):
        catalog = DataCatalog("my_catalog")
        assert catalog.name == "my_catalog"

    def test_datacatalog_namespace(self):
        assert DataCatalog("my_catalog").namespace("trading") == "my_catalog.trading"

    def test_database_namespace(self):
        assert Database("finance_db").namespace("trading") == "trading"


class TestSchema:

    def test_table_registered_in_schema(self):
        schema = Schema("trading")
        table = Table("trades", [], schema)
        assert table in schema.tables

    def test_multiple_tables_registered(self):
        schema = Schema("trading")
        t1 = Table("trades", [], schema)
        t2 = Table("accounts", [], schema)
        assert t1 in schema.tables
        assert t2 in schema.tables

    def test_tables_order_preserved(self):
        schema = Schema("trading")
        t1 = Table("trades", [], schema)
        t2 = Table("accounts", [], schema)
        assert schema.tables == [t1, t2]

    def test_empty_schema_has_no_tables(self):
        schema = Schema("empty")
        assert schema.tables == []

    def test_none_schema_does_not_raise(self):
        table = Table("orphan", [], None)
        assert table.schema is None

    def test_table_holds_schema_reference(self):
        schema = Schema("trading")
        table = Table("trades", [], schema)
        assert table.schema is schema

    def test_columns_assigned_to_table(self):
        schema = Schema("trading")
        col = Column("id", "INT")
        table = Table("trades", [col], schema)
        assert col.table is table


class TestQualifiedName:

    def test_no_schema(self):
        table = Table("trades", [])
        assert table.qualified_name == "trades"

    def test_schema_no_datastore(self):
        table = Table("trades", [], Schema("trading"))
        assert table.qualified_name == "trading.trades"

    def test_schema_with_database(self):
        table = Table("trades", [], Schema("trading", Database("db")))
        assert table.qualified_name == "trading.trades"

    def test_schema_with_datacatalog(self):
        table = Table("trades", [], Schema("trading", DataCatalog("my_catalog")))
        assert table.qualified_name == "my_catalog.trading.trades"


class TestColumnNullable:

    def test_nullable_by_default(self):
        assert Column("name", "VARCHAR").nullable is True

    def test_not_null(self):
        assert Column("name", "VARCHAR", nullable=False).nullable is False

    def test_primary_key_is_not_nullable(self):
        assert Column("id", "INTEGER", primary_key=True).nullable is False


_FIRMS = _JoinTable("firms", [("ID", "INT")], primary_key=["ID"])


_PEOPLE = _JoinTable("people", [("ID", "INT"), ("FIRMID", "INT"), ("MANAGERID", "INT")], primary_key=["ID"])


def _equal(left, right):
    return ComparisonOperation(left, ComparisonOperator.EQUAL, right)


def test_the_join_types_are_ansi_sqls():
    assert [k.name for k in JoinKind] == ["INNER", "LEFT", "RIGHT", "FULL"]


def test_a_join_is_a_target_a_condition_and_a_kind():
    condition = _equal(_FIRMS.columns[0], _PEOPLE.columns[1])
    join = JoinOperation("People", _PEOPLE, condition, JoinKind.LEFT)
    assert join.target is _PEOPLE and join.operation is condition and join.kind is JoinKind.LEFT
    assert join.table is _PEOPLE


def test_the_owner_of_a_column_says_which_side_it_is_on():
    join = JoinOperation("People", _PEOPLE, _equal(_FIRMS.columns[0], _PEOPLE.columns[1]), JoinKind.INNER)
    assert [join.is_target(c) for c in join.columns()] == [False, True]
    assert join.keys() == (_FIRMS.columns[0], _PEOPLE.columns[1])
    # the written order does not matter: the key still reads (from what is joined from, of the target)
    reversed_join = JoinOperation("People", _PEOPLE, _equal(_PEOPLE.columns[1], _FIRMS.columns[0]), JoinKind.INNER)
    assert reversed_join.keys() == (_FIRMS.columns[0], _PEOPLE.columns[1])


def test_a_condition_can_be_more_than_one_column_equal_to_another():
    condition = LogicalOperation(_equal(_FIRMS.columns[0], _PEOPLE.columns[1]), LogicalOperator.AND,
                                 ComparisonOperation(_PEOPLE.columns[0], ComparisonOperator.GREATER_THAN, _FIRMS.columns[0]))
    join = JoinOperation("People", _PEOPLE, condition, JoinKind.INNER)
    assert len(join.columns()) == 4
    with pytest.raises(ValueError, match="no key"):
        join.keys()


def test_a_column_with_no_owner_is_refused_when_the_join_is_made():
    with pytest.raises(ValueError, match="no owner"):
        JoinOperation("People", _PEOPLE, _equal(_JoinColumn("ID", "INT"), _PEOPLE.columns[1]), JoinKind.INNER)


def test_one_table_on_both_sides_is_joined_to_an_alias_of_it_that_owns_its_columns():
    manager_id = _PEOPLE.columns[2]
    join = JoinOperation.on_keys("manager", _PEOPLE, manager_id, _PEOPLE.columns[0], JoinKind.LEFT)
    assert isinstance(join.target, _JoinAlias) and join.target.name == "manager" and join.table is _PEOPLE
    source, target = join.keys()
    assert source is manager_id and target.owner is join.target and target.name == "ID"
    assert [join.is_target(c) for c in (source, target)] == [False, True]


def test_a_different_table_is_joined_as_it_is():
    join = JoinOperation.on_keys("firm", _FIRMS, _PEOPLE.columns[1], _FIRMS.columns[0], JoinKind.LEFT)
    assert join.target is _FIRMS


# --- from test_relation.py
# Relations: a relation has columns, a named relation has a name, and a table alias is a relation under a name.

_OWNER_ACCOUNTS = _OwnerTable('accounts', [])


_ID = Column("ID", "INT", _OWNER_ACCOUNTS)


_NAME = Column("NAME", "VARCHAR", _OWNER_ACCOUNTS)


_TABLE = Table("accounts", [_ID, _NAME])


def test_a_table_and_a_view_are_named_relations():
    view = View("v", "s", _TABLE, [Alias(_NAME, "name")])
    for named in (_TABLE, view):
        assert isinstance(named, NamedRelation) and isinstance(named, Relation)
    assert _TABLE.name == "accounts" and view.name == "v"


def test_a_select_is_an_expression_as_well_as_a_relation_but_a_union_is_not():
    """A SELECT of one column can stand where a value does (a scalar subquery); a union of two cannot. The specs that read a subquery in a filter
    show how it is written; this is only the type a query has."""
    select = QuerySpecification([_ID], NoOperation(), table=_TABLE)
    ordered = OrderedQuerySpecification([_ID], NoOperation(), table=_TABLE)
    view = View("v", "s", _TABLE, [Alias(_NAME, "name")])
    for query in (select, ordered, view):
        assert isinstance(query, RelationalOperationElement) and isinstance(query, Relation)
    assert not isinstance(UnionOperation(select, select), RelationalOperationElement)


def test_a_query_is_a_relation_that_has_no_name():
    select = QuerySpecification([_NAME, _ID], NoOperation(), table=_TABLE)
    ordered = OrderedQuerySpecification([_NAME], NoOperation(), table=_TABLE)
    for query in (select, ordered):
        assert isinstance(query, QueryExpression) and isinstance(query, Relation)
        assert not isinstance(query, NamedRelation)


def test_the_columns_of_each_relation():
    # a table's Columns, in the order it was given them
    assert list(_TABLE.columns) == [_ID, _NAME]
    # a query's display list
    assert list(QuerySpecification([_NAME, _ID], NoOperation(), table=_TABLE).columns) == [_NAME, _ID]
    # a view's projection, then the milestoning columns of its root
    view = View("v", "s", _TABLE, [Alias(_NAME, "name")])
    assert [c.name for c in view.columns if isinstance(c, Alias)] == ["name"]
    # a relation is given its columns
    assert list(Relation([_ID]).columns) == [_ID]


def test_a_table_alias_is_a_named_relation_with_the_columns_of_what_it_names():
    query = QuerySpecification([_NAME], NoOperation(), table=_TABLE)
    alias = TableAlias(query, "relation1")
    assert isinstance(alias, NamedRelation) and alias.name == "relation1" and alias.relation is query
    assert list(alias.columns) == [_NAME]


def test_an_alias_of_a_table_has_columns_of_its_own_that_it_owns():
    alias = TableAlias(_TABLE, "a")
    columns = [c for c in alias.columns if isinstance(c, Column)]
    assert [(c.name, c.type) for c in columns] == [("ID", "INT"), ("NAME", "VARCHAR")]
    assert all(c.owner is alias and c is not original for c, original in zip(columns, _TABLE.columns))
    assert alias.column("ID", "INT") is alias.columns[0]
    made = alias.column("EXTRA", "DATE")  # a table in a finder lists only the columns it reads: the alias makes the rest
    assert made.owner is alias and alias.columns[-1] is made


def test_the_same_relation_can_be_read_under_two_names():
    query = QuerySpecification([_NAME], NoOperation(), table=_TABLE)
    first, second = TableAlias(query, "one"), TableAlias(query, "two")
    assert (first.name, second.name) == ("one", "two") and first.relation is second.relation


def test_a_columns_owner_is_a_relation():
    owner = Table("accounts", [])
    assert Column("ID", "INT", owner).owner is owner
    assert Column("ID", "INT", owner).owner_name == "accounts"
    # a query read under a name is owned by the alias
    alias = TableAlias(QuerySpecification([_NAME], NoOperation(), table=_TABLE), "relation1")
    assert Column("name", "VARCHAR", alias).owner_name == "relation1"
    # until a table claims it, a column has no owner
    assert Column("ID", "INT").owner is None


def test_a_name_is_not_an_owner():
    import pytest
    with pytest.raises(TypeError, match="owned by a Relation"):
        Column("ID", "INT", "accounts")  # pyright: ignore[reportArgumentType]


def test_a_table_is_the_owner_of_its_columns():
    first, second = Column("ID", "INT"), Column("NAME", "VARCHAR")
    table = Table("accounts", [first, second])
    assert first.owner is table and second.owner is table and first.table is table
    # a milestoned table owns its milestoning columns too
    from model.milestoning import MilestonedTable, ProcessingTemporalColumns
    start, end = Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")
    milestoned = MilestonedTable("trades", [], ProcessingTemporalColumns(start, end))
    assert start.owner is milestoned and end.owner is milestoned


def test_a_column_with_no_owner_says_so_when_its_owner_is_needed():
    import pytest
    orphan = Column("ID", "INT")
    with pytest.raises(ValueError, match="Column 'ID' has no owner"):
        orphan.owner_relation
    with pytest.raises(ValueError, match="no owner"):
        orphan.owner_name
    # a column of a table has one
    table = Table("accounts", [("NAME", "VARCHAR")])
    assert table.columns[0].owner_relation is table and table.columns[0].owner_name == "accounts"


def test_a_column_of_an_unnamed_relation_has_no_name_to_read_it_by():
    import pytest
    query = QuerySpecification([_NAME], NoOperation(), table=_TABLE)
    with pytest.raises(TypeError, match="has no name"):
        Column("name", "VARCHAR", query).owner_name


def test_a_table_is_made_of_names_and_types():
    table = Table("accounts", [("ID", "INT"), ("NAME", "VARCHAR")])
    assert [(c.name, c.type) for c in table.columns] == [("ID", "INT"), ("NAME", "VARCHAR")]
    assert all(c.owner is table and c.table is table for c in table.columns)
    # a column that is more than a name and a type is a Column, and the two can be mixed
    key = Column("ID", "INT", primary_key=True)
    mixed = Table("accounts", [key, ("NAME", "VARCHAR")])
    assert mixed.columns[0] is key and key.owner is mixed and mixed.columns[1].name == "NAME"
    assert Table("empty").columns == []


def test_add_column_adds_a_column_the_table_owns():
    table = Table("accounts", [("ID", "INT")])
    name = table.add_column("NAME", "VARCHAR")
    key = table.add_column("CODE", "VARCHAR", primary_key=True)
    assert [c.name for c in table.columns] == ["ID", "NAME", "CODE"]
    assert name.owner is table and name.table is table and name.nullable
    assert key.primary_key and not key.nullable
    assert table.add_column("AGE", "INT", nullable=False).nullable is False
    # a relation that reads the table sees its columns
    assert len(TableAlias(table, "a").columns) == 4


def test_a_column_name_is_used_once_in_a_table():
    import pytest
    with pytest.raises(ValueError, match="Duplicate column name 'ID' in table 'accounts'"):
        Table("accounts", [("ID", "INT"), ("ID", "INT")])
    table = Table("accounts", [("ID", "INT")])
    with pytest.raises(ValueError, match="Duplicate column name 'ID'"):
        table.add_column("ID", "INT")
    with pytest.raises(ValueError, match="Duplicate column name 'ID'"):
        Table("accounts", [("ID", "INT"), ("ID", "INT")])


def test_a_milestoned_table_is_made_of_names_and_types_too():
    from model.milestoning import MilestonedTable, ProcessingTemporalColumns
    milestoned = MilestonedTable("trades", [("ID", "INT")], ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"),
                                                                                       Column("out_z", "TIMESTAMP")))
    assert [c.name for c in milestoned.columns] == ["ID"] and milestoned.columns[0].owner is milestoned


def test_a_table_takes_its_primary_key_in_the_constructor():
    table = Table("accounts", [("ID", "INT"), ("REGION", "VARCHAR"), ("NAME", "VARCHAR")], primary_key=["ID", "REGION"])
    id_, region, name = table.columns
    assert id_.primary_key and region.primary_key and not name.primary_key
    # a primary key is never null
    assert not id_.nullable and not region.nullable and name.nullable
    assert table.primary_key == [id_, region]
    assert Table("none", [("ID", "INT")]).primary_key == []


def test_the_primary_key_can_name_columns_or_be_them():
    key = Column("ID", "INT")
    table = Table("accounts", [key, ("NAME", "VARCHAR")], primary_key=[key])
    assert key.primary_key and table.primary_key == [key]
    # a column already made a key stays one
    assert Table("accounts", [Column("ID", "INT", primary_key=True)], primary_key=["ID"]).primary_key[0].primary_key


def test_a_primary_key_is_a_column_of_the_table():
    import pytest
    with pytest.raises(ValueError, match="Primary key column 'MISSING' is not a column of table 'accounts'"):
        Table("accounts", [("ID", "INT")], primary_key=["MISSING"])
    with pytest.raises(ValueError, match="Primary key column 'ID' is not a column of table 'accounts'"):
        Table("accounts", [("ID", "INT")], primary_key=[Column("ID", "INT")])  # another column of that name


def test_a_milestoned_table_has_a_primary_key_too():
    from model.milestoning import MilestonedTable, ProcessingTemporalColumns
    milestoned = MilestonedTable("trades", [("ID", "INT"), ("SYM", "VARCHAR")],
                                 ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")),
                                 primary_key=["ID"])
    assert [c.name for c in milestoned.primary_key] == ["ID"]
    # add_column makes a key the same way
    table = Table("t")
    key = table.add_column("ID", "INT", primary_key=True)
    assert table.primary_key == [key] and not key.nullable


# --- from test_query_of.py
# A query that a class is mapped to is an alias of a query expression: a SELECT, or the UNION ALL of the SELECTs of the sets of a class. A table, and an alias of a table, is not.

_PEOPLE_query_of = Table("people", [("id", "INT"), ("name", "VARCHAR")])


def test_a_table_and_an_alias_of_a_table_are_not_queries():
    assert query_of(_PEOPLE_query_of) is None
    assert query_of(TableAlias(_PEOPLE_query_of, "p")) is None


def test_an_alias_of_a_select_is_a_query():
    select = parse_query("SELECT id, name FROM people", [_PEOPLE_query_of])
    assert isinstance(select, QuerySpecification)
    alias = TableAlias(select, "PEOPLE_Q", [("id", "INT"), ("name", "VARCHAR")])
    assert query_of(alias) is alias


def test_the_union_of_sets_is_a_table_alias_of_a_union_and_a_query():
    sets = [(TableAlias(parse_query("SELECT id, name FROM people", [_PEOPLE_query_of]), name, [("id", "INT"), ("name", "VARCHAR")]), name.lower())
            for name in ("A", "B")]
    union = union_alias("PEOPLE_SETS", sets, "People")
    assert type(union) is TableAlias and isinstance(union.relation, UnionOperation)
    assert query_of(union) is union


# --- from test_milestoning_scheme.py
# A milestoning scheme is one of the supported milestonings, and not any set of columns.

@pytest.mark.parametrize("columns, kind", [
    (dict(processing_start="in_z", processing_end="out_z"), "processing_only"),
    (dict(business_date="d"), "business_date"),
    (dict(business_date="d", processing_start="in_z", processing_end="out_z"), "business_date_processing"),
    (dict(business_date_from="f", business_date_to="t", processing_start="in_z", processing_end="out_z"), "bitemporal"),
    (dict(business_date_from="f", business_date_to="t"), "business_date_range"),
    (dict(processing_datetime="taken_at"), "processing_snapshot"),
])
def test_each_supported_set_of_columns_is_a_kind(columns, kind):
    assert MilestoningScheme("any name", **columns).kind() == kind


@pytest.mark.parametrize("columns, message", [
    (dict(), "has no columns"),
    (dict(processing_start="in_z"), "has both processing_start and processing_end"),
    (dict(processing_end="out_z"), "has both processing_start and processing_end"),
    (dict(business_date_from="f"), "has both business_date_from and business_date_to"),
    (dict(business_date_to="t", business_date="d"), "has both business_date_from and business_date_to"),
    (dict(business_date="d", business_date_from="f", business_date_to="t"), "a business date .* or a business range .*, not both"),
    (dict(processing_datetime="taken_at", processing_start="in_z", processing_end="out_z"),
     "cannot be combined with processing_start, processing_end"),
    (dict(processing_datetime="taken_at", business_date="d"), "cannot be combined with business_date"),
])
def test_any_other_set_of_columns_is_refused(columns, message):
    with pytest.raises(ValueError, match=message):
        MilestoningScheme("odd", **columns).kind()


# --- the key of a step
# Steps that say the same are one step: specced in finance_specs (the_same_dated_navigation_written_twice_is_one_join) and in
# milestoned_union_specs. What a finder query cannot show is what the key does not say.

def _step(parent=None, *, date=None, kwargs=None, name='accounts'):
    from model.relational import JoinTreeNodeOperation, Table
    owner, target = Table('owners', []), Table('accounts', [])
    join = JoinOperation.on_keys(name, target, Column('id', 'INT', owner), Column('owner_id', 'INT', target), JoinKind.LEFT)
    if kwargs is not None:
        join.filter_kwargs = kwargs
    return JoinTreeNodeOperation(join, parent, many=True, optional=True, business_date=date)


def test_steps_that_say_the_same_are_one_step():
    import datetime
    first, second = _step(date=datetime.date(2024, 1, 1)), _step(date=datetime.date(2024, 1, 1))
    assert first == second and hash(first) == hash(second)
    assert len({first, second}) == 1


def test_steps_given_other_dates_or_names_are_two_steps():
    import datetime
    assert _step(date=datetime.date(2024, 1, 1)) != _step(date=datetime.date(2024, 1, 2))
    assert _step(name='accounts') != _step(name='holdings')


def test_a_step_below_another_is_that_step_and_what_is_below_it():
    assert _step(_step(), name='holdings') == _step(_step(), name='holdings')
    assert _step(_step(date=None), name='holdings') != _step(_step(name='other'), name='holdings')


def test_a_filter_that_reads_a_step_below_its_own_has_a_key():
    """The key of a step with such a filter is not the key of that step again."""
    from model.relational import ColumnWithJoin, ComparisonOperation, ComparisonOperator, StringConstantOperation
    step = _step()
    below = _step(step, name='regions')
    step.join.filter = ComparisonOperation(ColumnWithJoin(Column('name', 'VARCHAR', below.join.table), below), ComparisonOperator.EQUAL,
                                           StringConstantOperation('East'))
    assert step.key() == step.key()


def test_values_that_cannot_be_compared_make_a_step_that_is_only_itself():
    first, second = _step(kwargs={'names': ['a']}), _step(kwargs={'names': ['a']})
    assert first == first and first != second
