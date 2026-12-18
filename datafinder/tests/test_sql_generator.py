"""Tests of sql_generator.py: the SQL written for a query, and for the DDL of a view."""
import datetime

import pytest

from datafinder import IntegerAttribute, StringAttribute, to_sql
from datafinder.sql_generator import view_sql_to_string
from datafinder.sql_planner import plan_condition
from datafinder.sql_query_builder import build_as_of_join_condition, check_view_joins
from datafinder.sql_strings import to_sql_string
from datafinder.typed_attributes import DateAttribute, DateTimeAttribute, DoubleAttribute
from model.milestoning import (
    BiTemporalColumns,
    BusinessDateAndProcessingTemporalColumns,
    MilestonedTable,
    ProcessingTemporalColumns,
    SingleBusinessDateColumn,
)
from model.relational import (
    Alias,
    Column,
    ColumnWithJoin,
    ComparisonOperation,
    ComparisonOperator,
    CountAllOperation,
    JoinKind,
    JoinOperation,
    JoinTreeNodeOperation,
    LogicalOperation,
    LogicalOperator,
    NoOperation,
    Table,
    Table as _OwnerTable,
)
from model.view import View, ViewDefinitionError


# --- from test_sql_generator.py

_OWNER_A = _OwnerTable('a', [])


_OWNER_ACCOUNTS = _OwnerTable('accounts', [])


_OWNER_ACCOUNT_MASTER = _OwnerTable('account_master', [])


_OWNER_B = _OwnerTable('b', [])


_OWNER_BOSS = _OwnerTable('boss', [])


_OWNER_C = _OwnerTable('c', [])


_OWNER_CHILD = _OwnerTable('child', [])


_OWNER_D = _OwnerTable('d', [])


_OWNER_EMPLOYEES = _OwnerTable('employees', [])


_OWNER_EVENTS = _OwnerTable('events', [])


_OWNER_FIRM = _OwnerTable('firm', [])


_OWNER_INSTRUMENTS = _OwnerTable('instruments', [])


_OWNER_ORDERS = _OwnerTable('orders', [])


_OWNER_ORG = _OwnerTable('org', [])


_OWNER_PARENT = _OwnerTable('parent', [])


_OWNER_PERSON = _OwnerTable('person', [])


_OWNER_PLAIN = _OwnerTable('plain', [])


_OWNER_PRICE = _OwnerTable('price', [])


_OWNER_RATES = _OwnerTable('rates', [])


_OWNER_REF_DATA_ACCOUNT_MASTER = _OwnerTable('ref_data.account_master', [])


_OWNER_T = _OwnerTable('t', [])


_OWNER_TRADES = _OwnerTable('trades', [])


_OWNER_TRADING_TRADES = _OwnerTable('trading.trades', [])


def _make_table_and_attr():
    col = Column("NAME", "VARCHAR")
    table = Table("accounts", [col])
    attr = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_ACCOUNTS)
    return table, attr


def _make_multi_col_table():
    name_col = Column("NAME", "VARCHAR")
    id_col = Column("ID", "INT")
    table = Table("accounts", [name_col, id_col])
    name_attr = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_ACCOUNTS)
    id_attr = IntegerAttribute("Id", "ID", "INT", _OWNER_ACCOUNTS)
    return table, name_attr, id_attr


class TestOrderBy:

    def test_finder_result_order_by_chaining(self):
        from datafinder import FinderResult, convert_inputs_and_select
        table, attr = _make_table_and_attr()
        result = convert_inputs_and_select(None, None, [attr], table, NoOperation())
        assert isinstance(result, FinderResult)
        chained = result.order_by(attr.ascending())
        assert chained is not result and len(chained._query.order_by) == 1
        assert result._query.order_by == []                                   # a step does not change the result it is made from


class TestGroupBy:

    def test_finder_result_group_by_chaining(self):
        from datafinder import FinderResult, convert_inputs_and_select
        table, name_attr, id_attr = _make_multi_col_table()
        result = convert_inputs_and_select(None, None, [name_attr], table, NoOperation())
        assert isinstance(result, FinderResult)
        chained = result.group_by(name_attr)
        assert chained is not result and len(chained._query.group_by) == 1
        assert result._query.group_by == []


class TestLimit:

    def test_finder_result_limit_chaining(self):
        from datafinder import FinderResult, convert_inputs_and_select
        table, attr = _make_table_and_attr()
        result = convert_inputs_and_select(None, None, [attr], table, NoOperation())
        assert isinstance(result, FinderResult)
        chained = result.limit(10)
        assert chained is not result and chained._query.limit == 10
        assert result._query.limit is None


def _make_double_attr():
    col = Column("PRICE", "DOUBLE")
    table = Table("trades", [col])
    attr = DoubleAttribute("Price", "PRICE", "DOUBLE", _OWNER_TRADES)
    return table, attr


class TestImplicitGroupBy:
    """With no group_by, a query that selects aggregates is grouped by its other columns; an aggregate read through a
    to-many association is also computed for each row of the root table."""

    @staticmethod
    def _firm_and_employee_ages(many: bool = True, root_key: bool = True):
        id_col = Column("ID", "INT", _OWNER_FIRM, primary_key=root_key)
        root = Table("firm", [id_col, Column("LEGALNAME", "VARCHAR", _OWNER_FIRM)])
        employees = Table("person", [])
        join = JoinOperation.on_keys("Employees", employees, Column("ID", "INT", _OWNER_FIRM), Column("FIRMID", "INT", _OWNER_PERSON), JoinKind.LEFT)
        node = JoinTreeNodeOperation(join, many=many)
        name = StringAttribute("Legal Name", "LEGALNAME", "VARCHAR", _OWNER_FIRM)
        age = IntegerAttribute("Employees Age", "AGE", "INT", _OWNER_PERSON, node)
        return root, name, age

    def _tail(self, sql):
        return sql[sql.index(" FROM "):]

    def test_aggregate_with_a_plain_column_groups_by_the_plain_column(self):
        root, name, _ = self._firm_and_employee_ages()
        price = DoubleAttribute("Price", "PRICE", "DOUBLE", _OWNER_FIRM)
        sql = to_sql(None, None, [name, price.sum()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.LEGALNAME")

    def test_only_aggregates_over_the_root_are_not_grouped(self):
        root, _, _ = self._firm_and_employee_ages()
        price = DoubleAttribute("Price", "PRICE", "DOUBLE", _OWNER_FIRM)
        assert "GROUP BY" not in to_sql(None, None, [price.sum(), price.average()], root, NoOperation())

    def test_count_all_with_a_plain_column_groups_by_the_plain_column(self):
        root, name, _ = self._firm_and_employee_ages()
        sql = to_sql(None, None, [name, CountAllOperation("firm")], root, NoOperation())
        assert sql.endswith("GROUP BY t0.LEGALNAME")

    def test_an_explicit_group_by_is_used_as_given(self):
        root, name, age = self._firm_and_employee_ages()
        sql = to_sql(None, None, [name, age.average()], root, NoOperation(), group_by=[name])
        assert sql.endswith("GROUP BY t0.LEGALNAME")
        assert "GROUP BY t0.ID" not in sql

    def test_aggregate_over_a_to_many_association_groups_by_the_root_key_and_the_plain_columns(self):
        root, name, age = self._firm_and_employee_ages()
        sql = to_sql(None, None, [name, age.average()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.ID, t0.LEGALNAME")

    def test_aggregate_alone_over_a_to_many_association_groups_by_the_root_key(self):
        root, _, age = self._firm_and_employee_ages()
        sql = to_sql(None, None, [age.average()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.ID")

    def test_aggregate_over_a_to_one_association_is_not_grouped_by_the_root_key(self):
        root, name, age = self._firm_and_employee_ages(many=False)
        sql = to_sql(None, None, [name, age.average()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.LEGALNAME")

    def test_aggregate_alone_over_a_to_one_association_is_not_grouped(self):
        root, _, age = self._firm_and_employee_ages(many=False)
        assert "GROUP BY" not in to_sql(None, None, [age.average()], root, NoOperation())

    def test_without_a_known_root_key_only_the_plain_columns_are_grouped(self):
        root, name, age = self._firm_and_employee_ages(root_key=False)
        sql = to_sql(None, None, [name, age.average()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.LEGALNAME")

    def test_a_plain_column_that_is_the_root_key_is_grouped_once(self):
        root, _, age = self._firm_and_employee_ages()
        key = IntegerAttribute("Id", "ID", "INT", _OWNER_FIRM)
        sql = to_sql(None, None, [key, age.average()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.ID")

    def test_a_scalar_function_of_a_column_is_grouped_by_its_expression(self):
        root, name, age = self._firm_and_employee_ages(many=False)
        sql = to_sql(None, None, [name.upper(), age.average()], root, NoOperation())
        assert sql.endswith("GROUP BY UPPER(t0.LEGALNAME)")

    def test_window_functions_are_not_grouped(self):
        root, name, _ = self._firm_and_employee_ages()
        price = DoubleAttribute("Price", "PRICE", "DOUBLE", _OWNER_FIRM)
        sql = to_sql(None, None, [name, price.rank(), price.sum()], root, NoOperation())
        assert sql.endswith("GROUP BY t0.LEGALNAME")


class TestChainedFunctions:
    """The result of a function has the functions of its type, so they chain."""

    @staticmethod
    def _sql(*columns):
        table = Table("t", [Column("name", "VARCHAR", _OWNER_T), Column("n", "DOUBLE", _OWNER_T)])
        return to_sql(None, None, list(columns), table, NoOperation())

    @staticmethod
    def _cols():
        return StringAttribute("Name", "name", "VARCHAR", _OWNER_T), DoubleAttribute("N", "n", "DOUBLE", _OWNER_T)

    def test_a_text_function_has_no_number_functions(self):
        name, _ = self._cols()
        assert not hasattr(name.upper(), "sqrt")
        assert not hasattr(name.length(), "upper")

    def test_a_result_is_not_changed_by_chaining_from_it(self):
        name, _ = self._cols()
        upper = name.upper()
        upper.length()
        assert self._sql(upper) == 'SELECT UPPER(t0.name) AS "Upper Name" FROM t AS t0'


class TestExpressionFilters:

    @staticmethod
    def _where(op):
        table = Table("t", [Column("a", "DOUBLE", _OWNER_T), Column("n", "VARCHAR", _OWNER_T)])
        return to_sql(None, None, [DoubleAttribute("A", "a", "DOUBLE", _OWNER_T)], table, op).split(" WHERE ")[1]

    @staticmethod
    def _cols():
        return DoubleAttribute("A", "a", "DOUBLE", _OWNER_T), StringAttribute("N", "n", "VARCHAR", _OWNER_T)

    def test_a_value_to_compare_with_must_be_simple(self):
        _, n = self._cols()
        with pytest.raises(TypeError, match="value to compare"):
            n.upper().eq([1])  # pyright: ignore[reportArgumentType]

    def test_an_expression_is_still_hashable_and_distinct(self):
        _, n = self._cols()
        one, two = n.upper(), n.upper()
        assert len({one, two}) == 2 and one is not two


class TestAlias:
    """alias() names a column in the result."""

    @staticmethod
    def _select(*columns):
        return to_sql(None, None, list(columns), Table("t", [Column("a", "INT", _OWNER_T)]), NoOperation())

    def test_aliasing_again_replaces_the_name(self):
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_T)
        assert self._select(attr.alias("A").alias("B")) == 'SELECT t0.id AS "B" FROM t AS t0'

    def test_an_alias_does_not_change_the_aliased_column(self):
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_T)
        attr.alias("Key")
        assert self._select(attr) == 'SELECT t0.id AS "Id" FROM t AS t0'


class TestMilestoningFilterShape:
    """The milestoning predicates are one flat AND, processing range first and business range second, in a WHERE
    clause and in a join's ON clause alike. A join's whole ON condition is parenthesised for readability."""

    _P = datetime.datetime(2017, 6, 11, 0, 0, 0)
    _B = datetime.date(2017, 6, 10)

    def _bitemporal(self, name="trades", infinite_datetime: str | None = "9999-12-31 23:59:59"):
        from model.milestoning import BiTemporalColumns, MilestonedTable
        mc = BiTemporalColumns(Column("from_z", "DATE"), Column("thru_z", "DATE"),
                               Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"),
                               processing_infinite_datetime=infinite_datetime, business_infinite_datetime=infinite_datetime)
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")], mc)

    def _processing_only(self, name="trades"):
        from model.milestoning import ProcessingTemporalColumns, MilestonedTable
        mc = ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"),
                                       processing_infinite_datetime="9999-12-31 23:59:59")
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")], mc)

    def _joined(self, target):
        root = Table("parent", [Column("id", "INT", _OWNER_PARENT)])
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", target), JoinKind.LEFT)
        return root, StringAttribute("Child Id", "id", "VARCHAR", target, JoinTreeNodeOperation(join))

    def test_bitemporal_where_is_one_flat_and_with_processing_first(self):
        sql = to_sql(self._B, self._P, [IntegerAttribute("Id", "id", "INT", _OWNER_TRADES)], self._bitemporal(), NoOperation())
        assert sql.endswith(
            "WHERE t0.in_z <= '2017-06-11 00:00:00' AND t0.out_z > '2017-06-11 00:00:00' "
            "AND t0.from_z <= '2017-06-10' AND t0.thru_z > '2017-06-10'")

    def test_user_filter_and_milestoning_are_one_flat_and(self):
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_TRADES)
        sql = to_sql(self._B, self._P, [attr], self._bitemporal(), attr.eq(1))
        assert sql.endswith(
            "WHERE t0.id = 1 AND t0.in_z <= '2017-06-11 00:00:00' AND t0.out_z > '2017-06-11 00:00:00' "
            "AND t0.from_z <= '2017-06-10' AND t0.thru_z > '2017-06-10'")

    def test_or_in_a_user_filter_keeps_its_parentheses(self):
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_TRADES)
        user_filter = LogicalOperation(attr.eq(1), LogicalOperator.OR, attr.eq(2))
        sql = to_sql(None, self._P, [attr], self._processing_only(), user_filter)
        assert sql.endswith(
            "WHERE (t0.id = 1 OR t0.id = 2) AND t0.in_z <= '2017-06-11 00:00:00' AND t0.out_z > '2017-06-11 00:00:00'")

    def test_null_end_keeps_the_parentheses_around_its_or(self):
        sql = to_sql(None, self._P, [IntegerAttribute("Id", "id", "INT", _OWNER_TRADES)],
                     self._bitemporal(infinite_datetime=None), NoOperation())
        assert sql.endswith("WHERE t0.in_z <= '2017-06-11 00:00:00' "
                            "AND (t0.out_z > '2017-06-11 00:00:00' OR t0.out_z IS NULL)")

    def test_a_join_through_an_optional_navigation_is_not_guarded(self):
        """The guard on an optional property is for what a query compares, not for the dates that choose
        which version of a milestoned table a join reads."""
        target = self._bitemporal("child")
        root = Table("parent", [Column("id", "INT", _OWNER_PARENT)])
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        attr = IntegerAttribute("Child Id", "id", "INT", _OWNER_CHILD, JoinTreeNodeOperation(join, optional=True))
        sql = to_sql(self._B, self._P, [attr], root, attr > 5)
        assert " ON (t0.id = t1.fk AND t1.in_z <= '2017-06-11 00:00:00' AND t1.out_z > '2017-06-11 00:00:00' " \
               "AND t1.from_z <= '2017-06-10' AND t1.thru_z > '2017-06-10')" in sql
        # a comparison the query makes on the optional value is still guarded
        assert sql.endswith(" WHERE t1.id IS NOT NULL AND t1.id > 5")

    def test_bitemporal_join_is_flat_inside_the_on_parentheses(self):

        root, attr = self._joined(self._bitemporal("child"))
        sql = to_sql(self._B, self._P, [attr], root, NoOperation())
        assert sql.endswith(
            " ON (t0.id = t1.fk AND t1.in_z <= '2017-06-11 00:00:00' AND t1.out_z > '2017-06-11 00:00:00' "
            "AND t1.from_z <= '2017-06-10' AND t1.thru_z > '2017-06-10')")

    def test_plain_join_has_its_condition_in_parentheses(self):
        root, attr = self._joined(self._processing_only("child"))
        sql = to_sql(None, None, [attr], root, NoOperation())
        assert sql.endswith(" ON (t0.id = t1.fk)")

    def test_processing_only_join_is_flat_inside_the_on_parentheses(self):
        root, attr = self._joined(self._processing_only("child"))
        sql = to_sql(None, self._P, [attr], root, NoOperation())
        assert sql.endswith(" ON (t0.id = t1.fk AND t1.in_z <= '2017-06-11 00:00:00' AND t1.out_z > '2017-06-11 00:00:00')")

    def test_date_range_filter_is_flat_with_processing_first(self):
        from datafinder.sql_query_builder import build_milestoning_filter_operation_for_date_range
        op = build_milestoning_filter_operation_for_date_range(
            datetime.date(2024, 1, 1), datetime.date(2024, 12, 31), self._P, self._bitemporal())
        assert op is not None
        sql = to_sql_string(plan_condition(op))
        assert "(" not in sql
        assert sql.index("in_z") < sql.index("out_z") < sql.index("from_z") < sql.index("thru_z")


class TestMilestoningOnJoinedTable:
    """Verify that milestoning is applied as a JOIN ON condition, not a WHERE clause,
    when the milestoned table is reached via a join rather than being the root table."""

    def _make_account_to_trade_reverse_join(self):
        from model.milestoning import ProcessingTemporalColumns, MilestonedTable

        # Non-milestoned root: Account
        account_id_col = Column("ID", "INT", _OWNER_ACCOUNT_MASTER)
        account_table = Table("account_master", [account_id_col])

        # Milestoned join target: Trade
        in_z = Column("in_z", "TIMESTAMP", _OWNER_TRADES)
        out_z = Column("out_z", "TIMESTAMP", _OWNER_TRADES)
        sym_col = Column("sym", "VARCHAR", _OWNER_TRADES)
        fk_col = Column("account_id", "INT", _OWNER_TRADES)
        mc = ProcessingTemporalColumns(in_z, out_z)
        trade_table = MilestonedTable("trades", [sym_col, fk_col, in_z, out_z], mc)

        # Reverse join: account_master.ID → trades.account_id
        join = JoinOperation.on_keys("Trade", trade_table, account_id_col, fk_col, JoinKind.LEFT)
        node = JoinTreeNodeOperation(join)
        sym_attr = StringAttribute("Trade Symbol", "sym", "VARCHAR", _OWNER_TRADES, node)
        return account_table, sym_attr

    def test_milestoning_appears_in_join_on_clause_not_where(self):
        """When the joined table is milestoned and processing_datetime is provided,
        the milestoning filter must be in the JOIN ON clause, not the WHERE clause."""
        account_table, sym_attr = self._make_account_to_trade_reverse_join()
        dt = datetime.datetime(2023, 1, 1, 12, 0, 0)
        sql = to_sql(None, dt, [sym_attr], account_table, NoOperation())

        assert "LEFT OUTER JOIN" in sql
        join_part = sql[sql.index("LEFT OUTER JOIN"):]
        assert "in_z" in join_part
        assert "out_z" in join_part
        assert "WHERE" not in sql

    def test_no_milestoning_on_join_when_no_processing_datetime(self):
        """When processing_datetime is None, no milestoning filter is added to the join."""
        account_table, sym_attr = self._make_account_to_trade_reverse_join()
        sql = to_sql(None, None, [sym_attr], account_table, NoOperation())

        assert "LEFT OUTER JOIN" in sql
        assert "in_z" not in sql
        assert "out_z" not in sql
        assert "WHERE" not in sql

    def test_milestoning_join_filter_uses_correct_processing_datetime(self):
        """The processing_datetime value is embedded in the JOIN ON milestoning filter."""
        account_table, sym_attr = self._make_account_to_trade_reverse_join()
        dt = datetime.datetime(2023, 6, 15, 9, 0, 0)
        sql = to_sql(None, dt, [sym_attr], account_table, NoOperation())

        assert "'2023-06-15 09:00:00'" in sql

    def test_root_milestoning_goes_to_where_joined_milestoning_goes_to_on(self):
        """When BOTH root and joined tables are milestoned, root milestoning is in WHERE
        and join milestoning is in the ON clause."""
        from model.milestoning import ProcessingTemporalColumns, MilestonedTable

        # Milestoned root: Trade
        in_z_root = Column("in_z", "TIMESTAMP", _OWNER_TRADES)
        out_z_root = Column("out_z", "TIMESTAMP", _OWNER_TRADES)
        fk_col = Column("account_id", "INT", _OWNER_TRADES)
        sym_col = Column("sym", "VARCHAR", _OWNER_TRADES)
        mc_root = ProcessingTemporalColumns(in_z_root, out_z_root)
        trade_table = MilestonedTable("trades", [sym_col, fk_col, in_z_root, out_z_root], mc_root)
        sym_attr = StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_TRADES)

        # Milestoned join target: Price
        in_z_price = Column("in_z", "TIMESTAMP", _OWNER_PRICE)
        out_z_price = Column("out_z", "TIMESTAMP", _OWNER_PRICE)
        price_col = Column("PRICE", "DOUBLE", _OWNER_PRICE)
        mc_price = ProcessingTemporalColumns(in_z_price, out_z_price)
        price_table = MilestonedTable("price", [price_col, in_z_price, out_z_price], mc_price)
        sym_fk = Column("sym", "VARCHAR", _OWNER_TRADES)
        sym_pk = Column("SYM", "VARCHAR", _OWNER_PRICE)
        join = JoinOperation.on_keys("Instrument", price_table, sym_fk, sym_pk, JoinKind.LEFT)
        price_attr = StringAttribute("Price", "PRICE", "DOUBLE", _OWNER_PRICE, JoinTreeNodeOperation(join))

        dt = datetime.datetime(2023, 1, 1, 12, 0, 0)
        sql = to_sql(None, dt, [sym_attr, price_attr], trade_table, NoOperation())

        where_pos = sql.index("WHERE")
        join_pos = sql.index("LEFT OUTER JOIN")
        # Root milestoning lands in WHERE
        where_clause = sql[where_pos:]
        assert "in_z" in where_clause
        # Join milestoning lands before WHERE (in the ON clause)
        on_clause = sql[join_pos:where_pos]
        assert "in_z" in on_clause


class TestJoinOrdering:
    """Joins must appear in a deterministic, insertion-order sequence."""

    def test_two_joins_order_is_stable(self):
        """Selecting columns from two different joined tables must always produce
        the joins in the same order regardless of Python set iteration."""
        account_id_col = Column("account_id", "INT", _OWNER_TRADES)
        sym_col = Column("sym", "VARCHAR", _OWNER_TRADES)
        trade_table = Table("trades", [account_id_col, sym_col])

        acct_id = Column("ID", "INT", _OWNER_ACCOUNTS)
        acct_table = Table("accounts", [acct_id])
        acct_join = JoinOperation.on_keys("account", acct_table, account_id_col, acct_id, JoinKind.LEFT)
        acct_node = JoinTreeNodeOperation(acct_join)

        inst_sym = Column("SYM", "VARCHAR", _OWNER_INSTRUMENTS)
        inst_table = Table("instruments", [inst_sym])
        inst_join = JoinOperation.on_keys("instrument", inst_table, sym_col, inst_sym, JoinKind.LEFT)
        inst_node = JoinTreeNodeOperation(inst_join)

        acct_name = StringAttribute("Account Id", "ID", "INT", _OWNER_ACCOUNTS, acct_node)
        inst_sym_attr = StringAttribute("Symbol", "SYM", "VARCHAR", _OWNER_INSTRUMENTS, inst_node)

        sqls = [
            to_sql(None, None, [acct_name, inst_sym_attr], trade_table, NoOperation()),
            to_sql(None, None, [acct_name, inst_sym_attr], trade_table, NoOperation()),
            to_sql(None, None, [acct_name, inst_sym_attr], trade_table, NoOperation()),
        ]
        assert sqls[0] == sqls[1] == sqls[2]
        assert sqls[0].index("accounts") < sqls[0].index("instruments")


class TestMultiHopJoins:
    """When traversing A→B→C, the B join must be emitted before the C join
    even when no columns from B are selected."""

    def _make_two_hop_setup(self):
        # Root: org table
        org_id = Column("id", "INT", _OWNER_ORG)
        org_table = Table("org", [org_id])

        # Intermediate: employees table
        emp_id = Column("id", "INT", _OWNER_EMPLOYEES)
        emp_org_fk = Column("org_id", "INT", _OWNER_EMPLOYEES)
        emp_mgr_fk = Column("manager_id", "INT", _OWNER_EMPLOYEES)
        emp_name = Column("name", "VARCHAR", _OWNER_EMPLOYEES)
        emp_table = Table("employees", [emp_id, emp_org_fk, emp_mgr_fk, emp_name])

        # Leaf: trades table (joined via employees.id → trades.employee_id)
        trade_sym = Column("sym", "VARCHAR", _OWNER_TRADES)
        trade_emp_fk = Column("employee_id", "INT", _OWNER_TRADES)
        trade_table = Table("trades", [trade_sym, trade_emp_fk])

        # Hop 1: org → employees
        emp_join = JoinOperation.on_keys("employees", emp_table, org_id, emp_org_fk, JoinKind.LEFT)
        emp_node = JoinTreeNodeOperation(emp_join)

        # Hop 2: employees → trades (parent = emp_node)
        trade_join = JoinOperation.on_keys("trades", trade_table, emp_id, trade_emp_fk, JoinKind.LEFT)
        trade_node = JoinTreeNodeOperation(trade_join, parent=emp_node)

        trade_sym_attr = StringAttribute("Symbol", "sym", "VARCHAR", _OWNER_TRADES, trade_node)
        return org_table, emp_node, trade_node, trade_sym_attr

    def test_ancestor_join_emitted_when_no_intermediate_column_selected(self):
        """Selecting only a leaf-table column must still emit the intermediate join."""
        org_table, emp_node, trade_node, trade_sym_attr = self._make_two_hop_setup()
        sql = to_sql(None, None, [trade_sym_attr], org_table, NoOperation())

        assert sql.count("LEFT OUTER JOIN") == 2

    def test_ancestor_join_appears_before_leaf_join(self):
        """The intermediate (employees) join must precede the leaf (trades) join."""
        org_table, emp_node, trade_node, trade_sym_attr = self._make_two_hop_setup()
        sql = to_sql(None, None, [trade_sym_attr], org_table, NoOperation())

        emp_pos = sql.index("employees")
        trades_pos = sql.index("trades", emp_pos + 1)
        assert emp_pos < trades_pos

    def test_three_join_chain_correct_order(self):
        """A→B→C→D produces joins in B, C, D order."""
        a_id = Column("id", "INT", _OWNER_A)
        a_table = Table("a", [a_id])

        b_id = Column("id", "INT", _OWNER_B)
        b_fk = Column("a_id", "INT", _OWNER_B)
        b_table = Table("b", [b_id, b_fk])

        c_id = Column("id", "INT", _OWNER_C)
        c_fk = Column("b_id", "INT", _OWNER_C)
        c_table = Table("c", [c_id, c_fk])

        d_val = Column("val", "VARCHAR", _OWNER_D)
        d_fk = Column("c_id", "INT", _OWNER_D)
        d_table = Table("d", [d_val, d_fk])

        b_join = JoinOperation.on_keys("b", b_table, a_id, b_fk, JoinKind.LEFT)
        b_node = JoinTreeNodeOperation(b_join)
        c_join = JoinOperation.on_keys("c", c_table, b_id, c_fk, JoinKind.LEFT)
        c_node = JoinTreeNodeOperation(c_join, parent=b_node)
        d_join = JoinOperation.on_keys("d", d_table, c_id, d_fk, JoinKind.LEFT)
        d_node = JoinTreeNodeOperation(d_join, parent=c_node)

        d_attr = StringAttribute("Val", "val", "VARCHAR", _OWNER_D, d_node)
        sql = to_sql(None, None, [d_attr], a_table, NoOperation())

        assert sql.count("LEFT OUTER JOIN") == 3
        b_pos = sql.index(" b ")
        c_pos = sql.index(" c ")
        d_pos = sql.index(" d ")
        assert b_pos < c_pos < d_pos


class TestEmbeddedJoinElision:
    """A joined property with a pre-built join-less alternate (Attribute.embedded / ColumnWithJoin.embedded)
    is only used when *every* reference to that join node has one — otherwise the real join is kept
    for all of them. See RelationalEmbeddedSetMapping / Join.embedded in model.relational_mapping. Which SQL is written for each is
    specced in embedded_specs; what is left is a property of the Python API."""

    def _make_trades_with_account_join(self):
        trades = Table("trading.trades", [])
        account_master = Table("ref_data.account_master", [])
        join = JoinOperation.on_keys(
            "account", account_master,
            Column("account_id", "INT", _OWNER_TRADING_TRADES), Column("ID", "INT", _OWNER_REF_DATA_ACCOUNT_MASTER), JoinKind.LEFT)
        node = JoinTreeNodeOperation(join, None)
        embedded_name = StringAttribute("Account Name", "acct_name", "VARCHAR", _OWNER_TRADING_TRADES, None)
        name_attr = StringAttribute(
            "Account Name", "ACCT_NAME", "VARCHAR", _OWNER_REF_DATA_ACCOUNT_MASTER, node, embedded=embedded_name,
        )
        id_attr = IntegerAttribute("Account Id", "ID", "INT", _OWNER_REF_DATA_ACCOUNT_MASTER, node)
        return trades, node, name_attr, id_attr

    def test_a_sort_cannot_be_aliased(self):
        attr = IntegerAttribute("Id", "id", "INT", _OWNER_T)
        assert not hasattr(attr.ascending(), "alias")


class TestJoinConditionOrder:
    """A join condition is written with the key column first."""

    @staticmethod
    def _sql(key_on_target: bool):
        person = Table("person", [])
        firm = Table("firm", [])
        join = JoinOperation.on_keys("Firm", firm, Column("FIRMID", "INT", _OWNER_PERSON),
                             Column("ID", "INT", _OWNER_FIRM, primary_key=key_on_target), JoinKind.LEFT)
        name = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_FIRM, JoinTreeNodeOperation(join))
        return to_sql(None, None, [name], person, NoOperation())

    def test_the_key_column_comes_first(self):
        assert self._sql(True).endswith("ON (t1.ID = t0.FIRMID)")

    def test_without_a_key_the_source_comes_first(self):
        assert self._sql(False).endswith("ON (t0.FIRMID = t1.ID)")


class TestOptionalPropertyGuard:
    """``col IS NOT NULL AND`` is written before an ordering or pattern comparison on an optional property. The
    guard does not change the rows, since such a comparison is never true for a missing value."""

    @staticmethod
    def _age(optional: bool = True, node=None):
        table = Table("person", [Column("AGE", "INT", _OWNER_PERSON), Column("NAME", "VARCHAR", _OWNER_PERSON)])
        age = IntegerAttribute("Age", "AGE", "INT", _OWNER_PERSON, node, optional=optional)
        name = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_PERSON, node, optional=optional)
        return table, age, name

    @staticmethod
    def _where(sql):
        return sql[sql.index(" WHERE "):]

    @pytest.mark.parametrize("compare,operator", [
        (lambda a: a > 30, ">"), (lambda a: a >= 30, ">="), (lambda a: a < 30, "<"), (lambda a: a <= 30, "<="),
    ])
    def test_an_ordering_comparison_is_guarded(self, compare, operator):
        table, age, _ = self._age()
        sql = to_sql(None, None, [age], table, compare(age))
        assert self._where(sql) == f" WHERE t0.AGE IS NOT NULL AND t0.AGE {operator} 30"

    @pytest.mark.parametrize("pattern,like", [
        (lambda n: n.contains("x"), "'%x%'"), (lambda n: n.starts_with("x"), "'x%'"), (lambda n: n.ends_with("x"), "'%x'"),
    ])
    def test_a_pattern_comparison_is_guarded(self, pattern, like):
        table, _, name = self._age()
        sql = to_sql(None, None, [name], table, pattern(name))
        assert self._where(sql) == f" WHERE t0.NAME IS NOT NULL AND t0.NAME LIKE {like}"

    def test_a_required_property_is_not_guarded(self):
        table, age, _ = self._age(optional=False)
        assert self._where(to_sql(None, None, [age], table, age > 30)) == " WHERE t0.AGE > 30"

    @pytest.mark.parametrize("compare", [lambda a: a.eq(30), lambda a: a.is_none(), lambda a: a.is_not_none()])
    def test_equality_and_null_tests_are_not_guarded(self, compare):
        table, age, _ = self._age()
        assert "IS NOT NULL AND" not in to_sql(None, None, [age], table, compare(age))

    def test_not_equal_is_not_guarded(self):
        table, _, name = self._age()
        assert "IS NOT NULL AND" not in to_sql(None, None, [name], table, name.ne("x"))

    def test_a_guarded_comparison_inside_or_keeps_its_meaning(self):
        table, age, _ = self._age()
        sql = to_sql(None, None, [age], table, age.eq(1).or_(age > 30))
        assert self._where(sql) == " WHERE t0.AGE = 1 OR (t0.AGE IS NOT NULL AND t0.AGE > 30)"

    def test_a_guarded_comparison_inside_and_is_one_more_condition(self):
        table, age, name = self._age()
        sql = to_sql(None, None, [age], table, age.eq(1).and_(name.starts_with("x")))
        assert self._where(sql) == " WHERE t0.AGE = 1 AND t0.NAME IS NOT NULL AND t0.NAME LIKE 'x%'"

    def test_a_value_reached_through_an_optional_navigation_is_guarded(self):
        join = JoinOperation.on_keys("Boss", Table("boss", []), Column("BOSS_ID", "INT", _OWNER_PERSON), Column("ID", "INT", _OWNER_BOSS), JoinKind.LEFT)
        for optional, guarded in ((True, True), (False, False)):
            node = JoinTreeNodeOperation(join, optional=optional)
            table, age, _ = self._age(optional=False, node=node)
            assert ("IS NOT NULL AND" in to_sql(None, None, [age], table, age > 30)) is guarded

    def test_an_optional_step_anywhere_on_the_way_counts(self):
        first = JoinOperation.on_keys("Boss", Table("boss", []), Column("BOSS_ID", "INT", _OWNER_PERSON), Column("ID", "INT", _OWNER_BOSS), JoinKind.LEFT)
        second = JoinOperation.on_keys("Boss", Table("boss", []), Column("BOSS_ID", "INT", _OWNER_BOSS), Column("ID", "INT", _OWNER_BOSS), JoinKind.LEFT)
        parent = JoinTreeNodeOperation(first, optional=True)
        child = JoinTreeNodeOperation(second, parent, optional=False)
        table, age, _ = self._age(optional=False, node=child)
        assert "IS NOT NULL AND" in to_sql(None, None, [age], table, age > 30)

    @pytest.mark.parametrize("nullable,optional,matches_null", [
        (True, False, True), (True, True, True), (False, False, False), (False, True, False),
    ])
    def test_not_in_follows_the_column_and_not_the_property(self, nullable, optional, matches_null):
        """``or col is null`` is written for a required property over a nullable column."""
        table = Table("person", [Column("NAME", "VARCHAR", _OWNER_PERSON)])
        name = StringAttribute("Name", "NAME", "VARCHAR", _OWNER_PERSON, nullable=nullable, optional=optional)
        sql = to_sql(None, None, [name], table, name.is_not_in(["x"]))
        assert ("t0.NAME IS NULL" in sql) is matches_null

    @pytest.mark.parametrize("nullable,optional,guarded", [
        (True, False, False), (True, True, True), (False, False, False), (False, True, True),
    ])
    def test_the_guard_follows_the_property_and_not_the_column(self, nullable, optional, guarded):
        """An optional property over a NOT NULL column is guarded, but not a required one over a nullable one."""
        table = Table("person", [Column("AGE", "INT", _OWNER_PERSON)])
        age = IntegerAttribute("Age", "AGE", "INT", _OWNER_PERSON, nullable=nullable, optional=optional)
        assert ("IS NOT NULL AND" in to_sql(None, None, [age], table, age > 30)) is guarded

    def test_having_is_not_guarded(self):
        table, age, name = self._age()
        sql = to_sql(None, None, [age, name.join(",")], table, NoOperation(), group_by=[age],
                     having=age > 20)
        assert sql.endswith("HAVING t0.AGE > 20")

    def test_a_guarded_comparison_in_a_case_is_guarded(self):
        from datafinder import when
        table, age, _ = self._age()
        sql = to_sql(None, None, [when(age > 30).then(1.0).otherwise(0.0).sum()], table, NoOperation())
        assert "WHEN t0.AGE IS NOT NULL AND t0.AGE > 30 THEN" in sql


class TestPerNavigationDates:
    """A step can be given its own dates. It uses them, and so does every step below it that is given none; a step given
    none uses those of the step above it, and at the top the query's."""

    _QUERY_P = datetime.datetime(2023, 12, 1, 0, 0, 0)
    _OWN_P = datetime.datetime(2021, 6, 1, 0, 0, 0)

    @staticmethod
    def _processing_table(name):
        from model.milestoning import MilestonedTable, ProcessingTemporalColumns
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")],
                               ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"),
                                                         processing_infinite_datetime="9999-12-31 23:59:59"))

    @staticmethod
    def _bitemporal_table(name):
        from model.milestoning import BiTemporalColumns, MilestonedTable
        mc = BiTemporalColumns(Column("from_z", "DATE"), Column("thru_z", "DATE"),
                               Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"),
                               processing_infinite_datetime="9999-12-31 23:59:59", business_infinite_datetime="9999-12-31 23:59:59")
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")], mc)

    def _step(self, target, parent=None, **dates):
        parent_table = Table("parent", []) if parent is None else parent.join.target
        join = JoinOperation.on_keys(target.name.title(), target, Column("id", "INT", parent_table), Column("fk", "INT", target), JoinKind.LEFT)
        return JoinTreeNodeOperation(join, parent, **dates)

    @staticmethod
    def _attr(step):
        return IntegerAttribute("Value", "id", "INT", step.join.target, step)

    def _sql(self, *attrs, business=None, business_to=None, processing=_QUERY_P):
        return to_sql(business, processing, list(attrs), Table("parent", [Column("id", "INT", _OWNER_PARENT)]), NoOperation(),
                      business_date_to=business_to)

    def test_a_step_without_dates_uses_the_querys(self):
        child = self._step(self._processing_table("child"))
        sql = self._sql(self._attr(child))
        assert "t1.in_z <= '2023-12-01 00:00:00'" in sql

    def test_a_step_given_a_processing_time_uses_it_and_not_the_querys(self):
        child = self._step(self._processing_table("child"), processing_datetime=self._OWN_P)
        sql = self._sql(self._attr(child))
        assert "t1.in_z <= '2021-06-01 00:00:00'" in sql
        assert "2023-12-01" not in sql

    def test_a_sibling_keeps_the_querys_time(self):
        given = self._step(self._processing_table("given"), processing_datetime=self._OWN_P)
        other = self._step(self._processing_table("other"))
        sql = self._sql(self._attr(given), self._attr(other))
        assert "t1.in_z <= '2021-06-01 00:00:00'" in sql
        assert "t2.in_z <= '2023-12-01 00:00:00'" in sql

    def test_a_step_below_one_given_a_time_uses_that_time(self):
        parent = self._step(self._processing_table("child"), processing_datetime=self._OWN_P)
        grandchild = self._step(self._processing_table("grandchild"), parent)
        sql = self._sql(self._attr(grandchild))
        assert "t1.in_z <= '2021-06-01 00:00:00'" in sql and "t2.in_z <= '2021-06-01 00:00:00'" in sql

    def test_a_step_given_its_own_time_overrides_the_one_above(self):
        parent = self._step(self._processing_table("child"), processing_datetime=self._OWN_P)
        own = datetime.datetime(2020, 1, 1, 0, 0, 0)
        grandchild = self._step(self._processing_table("grandchild"), parent, processing_datetime=own)
        sql = self._sql(self._attr(grandchild))
        # the step given its own time uses it, and the one above it keeps the time it was given
        assert sql.count("in_z <= '2021-06-01 00:00:00'") == 1 and sql.count("in_z <= '2020-01-01 00:00:00'") == 1
        assert "2023-12-01" not in sql

    def test_each_axis_is_taken_separately(self):
        step = self._step(self._bitemporal_table("child"), business_date=datetime.date(2015, 10, 16))
        sql = self._sql(self._attr(step), business=datetime.date(2017, 6, 10))
        assert "t1.from_z <= '2015-10-16'" in sql and "t1.thru_z > '2015-10-16'" in sql
        assert "t1.in_z <= '2023-12-01 00:00:00'" in sql

    def test_a_business_date_given_to_a_step_ends_the_querys_range(self):
        step = self._step(self._bitemporal_table("child"), business_date=datetime.date(2015, 10, 16))
        sql = self._sql(self._attr(step), business=datetime.date(2015, 1, 1), business_to=datetime.date(2015, 9, 1))
        assert "t1.from_z <= '2015-10-16'" in sql and "t1.thru_z > '2015-10-16'" in sql
        assert "t1.from_z <= '2015-09-01'" not in sql

    def test_a_step_with_no_date_of_its_own_keeps_the_querys_range(self):
        step = self._step(self._bitemporal_table("child"))
        sql = self._sql(self._attr(step), business=datetime.date(2015, 1, 1), business_to=datetime.date(2015, 9, 1))
        assert "t1.from_z <= '2015-09-01'" in sql and "t1.thru_z > '2015-01-01'" in sql

    def test_a_date_given_to_a_table_with_no_milestoning_is_passed_down_to_the_steps_below_it(self):
        plain = self._step(Table("plain", [Column("id", "INT", _OWNER_PLAIN), Column("fk", "INT", _OWNER_PLAIN)]),
                           processing_datetime=self._OWN_P)
        below = self._step(self._processing_table("below"), plain)
        sql = self._sql(self._attr(below))
        assert "in_z <= '2021-06-01 00:00:00'" in sql and "2023-12-01" not in sql

    def test_a_view_refuses_a_step_given_a_date(self):
        from model.view import View, ViewDefinitionError
        step = self._step(self._processing_table("child"), processing_datetime=self._OWN_P)
        view = View("v", "main", self._processing_table("parent"), [Alias(self._attr(step), "value")], NoOperation(), [])
        with pytest.raises(ViewDefinitionError, match="given a date, but a view has no dates"):
            check_view_joins(view)


class TestBusinessDateRangeOnly:
    """A table whose rows apply over a business date range and that has no processing columns."""

    _B = datetime.date(2017, 6, 10)
    _P = datetime.datetime(2017, 6, 11, 0, 0, 0)

    @staticmethod
    def _ranged(name="rates", infinite_datetime: str | None = None):
        from model.milestoning import BusinessDateRangeColumns, MilestonedTable
        mc = BusinessDateRangeColumns(Column("from_z", "DATE"), Column("thru_z", "DATE"),
                                      business_infinite_datetime=infinite_datetime)
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")], mc)

    def _id(self):
        return IntegerAttribute("Id", "id", "INT", _OWNER_RATES)

    def test_a_date_is_inside_the_range(self):
        sql = to_sql(self._B, None, [self._id()], self._ranged(), NoOperation())
        assert sql.endswith("WHERE t0.from_z <= '2017-06-10' AND (t0.thru_z > '2017-06-10' OR t0.thru_z IS NULL)")

    def test_an_infinite_end_date_is_compared_not_tested_for_null(self):
        sql = to_sql(self._B, None, [self._id()], self._ranged(infinite_datetime="9999-12-31"), NoOperation())
        assert sql.endswith("WHERE t0.from_z <= '2017-06-10' AND t0.thru_z > '2017-06-10'")

    def test_a_processing_time_has_no_column_to_filter(self):
        with_time = to_sql(self._B, self._P, [self._id()], self._ranged(), NoOperation())
        assert with_time == to_sql(self._B, None, [self._id()], self._ranged(), NoOperation())

    def test_a_date_range_overlaps_the_row_range(self):
        sql = to_sql(datetime.date(2020, 12, 1), None, [self._id()], self._ranged(), NoOperation(),
                     business_date_to=datetime.date(2021, 2, 1))
        assert sql.endswith("WHERE t0.from_z <= '2021-02-01' AND (t0.thru_z > '2020-12-01' OR t0.thru_z IS NULL)")

    def test_a_joined_table_with_a_range_uses_the_query_date(self):
        root = Table("parent", [Column("id", "INT", _OWNER_PARENT)])
        target = self._ranged("child")
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        attr = StringAttribute("Child Id", "id", "VARCHAR", _OWNER_CHILD, JoinTreeNodeOperation(join))
        sql = to_sql(self._B, None, [attr], root, NoOperation())
        assert "t1.from_z <= '2017-06-10' AND (t1.thru_z > '2017-06-10' OR t1.thru_z IS NULL)" in sql

    def test_a_view_pins_a_joined_range_to_the_root_rows_own_range_start(self):
        from model.view import View
        parent = self._ranged("parent")
        target = self._ranged("child")
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        attr = StringAttribute("Child Id", "id", "VARCHAR", _OWNER_CHILD, JoinTreeNodeOperation(join))
        view = View("v", "main", parent, [Alias(attr, "value")], NoOperation(), [])
        check_view_joins(view)

    def test_a_view_refuses_a_joined_range_when_the_root_has_no_business_date(self):
        from model.view import View, ViewDefinitionError
        parent = Table("parent", [Column("id", "INT", _OWNER_PARENT)])
        target = self._ranged("child")
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        attr = StringAttribute("Child Id", "id", "VARCHAR", _OWNER_CHILD, JoinTreeNodeOperation(join))
        view = View("v", "main", parent, [Alias(attr, "value")], NoOperation(), [])
        with pytest.raises(ViewDefinitionError, match="no business date to anchor"):
            check_view_joins(view)


class TestProcessingSnapshot:
    """A table with one datetime column holding the processing time each row was taken at."""

    _P = datetime.datetime(2024, 1, 1, 9, 0, 0)
    _P_TO = datetime.datetime(2024, 1, 2, 9, 0, 0)

    @staticmethod
    def _snapshot(name="quotes"):
        from model.milestoning import SingleProcessingDatetimeColumn, MilestonedTable
        mc = SingleProcessingDatetimeColumn(Column("taken_at", "TIMESTAMP"))
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")], mc)

    @staticmethod
    def _in_out(name="quotes"):
        from model.milestoning import ProcessingTemporalColumns, MilestonedTable
        mc = ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP"),
                                       processing_infinite_datetime="9999-12-31 23:59:59")
        return MilestonedTable(name, [("id", "INT"), ("fk", "INT")], mc)

    def _id(self, table="quotes"):
        return IntegerAttribute("Id", "id", "INT", Table(table, []))

    @staticmethod
    def _joined(target):
        root = Table("parent", [Column("id", "INT", _OWNER_PARENT)])
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", target), JoinKind.LEFT)
        return root, StringAttribute("Child Id", "id", "VARCHAR", target, JoinTreeNodeOperation(join))

    def test_the_processing_time_must_equal_the_snapshot_time(self):
        sql = to_sql(None, self._P, [self._id()], self._snapshot(), NoOperation())
        assert sql.endswith("WHERE t0.taken_at = '2024-01-01 09:00:00'")

    def test_the_time_is_compared_whole_and_never_cut_to_its_date(self):
        sql = to_sql(None, datetime.datetime(2024, 1, 1, 23, 30, 0), [self._id()], self._snapshot(), NoOperation())
        assert sql.endswith("WHERE t0.taken_at = '2024-01-01 23:30:00'")

    def test_no_processing_time_does_not_filter(self):
        assert "WHERE" not in to_sql(None, None, [self._id()], self._snapshot(), NoOperation())

    def test_a_business_date_does_not_filter_a_processing_snapshot(self):
        with_date = to_sql(datetime.date(2024, 1, 1), self._P, [self._id()], self._snapshot(), NoOperation())
        assert with_date == to_sql(None, self._P, [self._id()], self._snapshot(), NoOperation())

    def test_a_processing_range_has_both_ends_inclusive(self):
        sql = to_sql(None, self._P, [self._id()], self._snapshot(), NoOperation(), processing_datetime_to=self._P_TO)
        assert sql.endswith("WHERE t0.taken_at >= '2024-01-01 09:00:00' AND t0.taken_at <= '2024-01-02 09:00:00'")

    def test_a_joined_snapshot_table_uses_the_query_time(self):
        root, attr = self._joined(self._snapshot("child"))
        sql = to_sql(None, self._P, [attr], root, NoOperation())
        assert "t1.taken_at = '2024-01-01 09:00:00'" in sql

    def test_a_joined_snapshot_table_is_read_within_the_query_range(self):
        root, attr = self._joined(self._snapshot("child"))
        sql = to_sql(None, self._P, [attr], root, NoOperation(), processing_datetime_to=self._P_TO)
        assert "t1.taken_at >= '2024-01-01 09:00:00' AND t1.taken_at <= '2024-01-02 09:00:00'" in sql

    def test_a_joined_processing_interval_overlaps_the_query_range(self):
        root, attr = self._joined(self._in_out("child"))
        sql = to_sql(None, self._P, [attr], root, NoOperation(), processing_datetime_to=self._P_TO)
        assert "t1.in_z <= '2024-01-02 09:00:00' AND t1.out_z > '2024-01-01 09:00:00'" in sql

    def test_a_time_given_to_a_step_is_a_point_and_ends_the_range(self):
        from model.relational import JoinTreeNodeOperation as Node
        target = self._snapshot("child")
        join = JoinOperation.on_keys("Child", target, Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        own = datetime.datetime(2024, 1, 5, 9, 0, 0)
        attr = StringAttribute("Child Id", "id", "VARCHAR", _OWNER_CHILD, Node(join, processing_datetime=own))
        sql = to_sql(None, self._P, [attr], Table("parent", [Column("id", "INT", _OWNER_PARENT)]), NoOperation(),
                     processing_datetime_to=self._P_TO)
        assert "t1.taken_at = '2024-01-05 09:00:00'" in sql and ">=" not in sql

    def test_a_view_pins_a_joined_snapshot_to_the_root_rows_own_snapshot_time(self):
        from model.view import View
        parent = self._snapshot("parent")
        join = JoinOperation.on_keys("Child", self._snapshot("child"), Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        view = View("v", "main", parent, [Alias(StringAttribute("Child Id", "id", "VARCHAR", _OWNER_CHILD, JoinTreeNodeOperation(join)), "value")], NoOperation(), [])
        check_view_joins(view)

    def test_a_view_refuses_a_joined_snapshot_when_the_root_has_no_processing_time(self):
        from model.view import View, ViewDefinitionError
        parent = Table("parent", [Column("id", "INT", _OWNER_PARENT)])
        join = JoinOperation.on_keys("Child", self._snapshot("child"), Column("id", "INT", _OWNER_PARENT), Column("fk", "INT", _OWNER_CHILD), JoinKind.LEFT)
        view = View("v", "main", parent, [Alias(StringAttribute("Child Id", "id", "VARCHAR", _OWNER_CHILD, JoinTreeNodeOperation(join)), "value")], NoOperation(), [])
        with pytest.raises(ViewDefinitionError, match="no processing time to anchor"):
            check_view_joins(view)


class TestJoinOperationCondition:
    """A join is a target, a condition and an ANSI join type; the columns' owners say which side each is on."""

    _FIRMS = Table("firms", [Column("id", "INT"), Column("region", "VARCHAR")])
    _PEOPLE = Table("people", [Column("id", "INT"), Column("firm_id", "INT"), Column("manager_id", "INT"),
                               Column("name", "VARCHAR")])

    def _name_through(self, join: JoinOperation, source_table: Table):
        node = JoinTreeNodeOperation(join)
        return source_table, StringAttribute("Name", "name", "VARCHAR", join.table, node)

    def test_the_kind_of_the_join_is_the_one_written(self):
        for kind, word in ((JoinKind.INNER, "INNER JOIN"), (JoinKind.LEFT, "LEFT OUTER JOIN"),
                           (JoinKind.RIGHT, "RIGHT OUTER JOIN"), (JoinKind.FULL, "FULL OUTER JOIN")):
            join = JoinOperation.on_keys("people", self._PEOPLE, self._FIRMS.columns[0], self._PEOPLE.columns[1], kind)
            table, name = self._name_through(join, self._FIRMS)
            assert f" {word} people AS t1 ON (t0.id = t1.firm_id)" in to_sql(None, None, [name], table, NoOperation())

    def test_a_condition_can_be_more_than_one_equality(self):
        condition = LogicalOperation(
            ComparisonOperation(self._FIRMS.columns[0], ComparisonOperator.EQUAL, self._PEOPLE.columns[1]),
            LogicalOperator.AND,
            ComparisonOperation(self._FIRMS.columns[1], ComparisonOperator.NOT_EQUAL, self._PEOPLE.columns[3]))
        join = JoinOperation("people", self._PEOPLE, condition, JoinKind.INNER)
        table, name = self._name_through(join, self._FIRMS)
        sql = to_sql(None, None, [name], table, NoOperation())
        assert "INNER JOIN people AS t1 ON (t0.id = t1.firm_id AND t0.region <> t1.name)" in sql

    def test_a_table_joined_to_itself_reads_through_an_alias_of_it(self):
        join = JoinOperation.on_keys("manager", self._PEOPLE, self._PEOPLE.columns[2], self._PEOPLE.columns[0], JoinKind.LEFT)
        table, name = self._name_through(join, self._PEOPLE)
        sql = to_sql(None, None, [name], table, NoOperation())
        assert "FROM people AS t0 LEFT OUTER JOIN people AS t1 ON (t0.manager_id = t1.id)" in sql


# --- from test_view_sql.py

"""Join checks and rendering for views: anchoring to the root row, and the DDL."""


_OWNER_LEAF = _OwnerTable('leaf', [])


_OWNER_MID = _OwnerTable('mid', [])


_OWNER_ROOT = _OwnerTable('root', [])


def _processing(name):
    return MilestonedTable(name, [], ProcessingTemporalColumns(Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")))


def _business(name):
    return MilestonedTable(name, [], SingleBusinessDateColumn(Column("bdate", "DATE")))


def _bitemporal(name):
    return MilestonedTable(name, [], BiTemporalColumns(Column("d_from", "DATE"), Column("d_to", "DATE"),
                                                       Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")))


def _node(child, name="Child"):
    join = JoinOperation.on_keys(name, child, Column("fk", "INT", _OWNER_ROOT), Column("id", "INT", child), JoinKind.LEFT)
    return JoinTreeNodeOperation(join, None)


def _alias(name, table="root", node=None):
    return Alias(ColumnWithJoin(Column(name, "VARCHAR", _OwnerTable(table, [])), node), name)


def test_rendering_pins_the_joined_table_to_the_root_row():
    root, child = _processing("root"), _processing("child")
    node = _node(child)
    view = View("v", "s", root, [_alias("x"), _alias("y", "child", node)])
    sql = view_sql_to_string(view)
    assert node.join.filter is None
    assert id(node) in view.join_filters
    assert "t1.in_z <= t0.in_z" in sql


def test_processing_child_needs_a_processing_root():
    view = View("v", "s", _business("root"), [_alias("y", "child", _node(_processing("child")))])
    with pytest.raises(ViewDefinitionError, match="no processing time"):
        check_view_joins(view)


@pytest.mark.parametrize("child", [_business, _bitemporal])
def test_business_child_needs_a_business_root(child):
    view = View("v", "s", _processing("root"), [_alias("y", "child", _node(child("child")))])
    with pytest.raises(ViewDefinitionError, match="no business date"):
        check_view_joins(view)


def test_bitemporal_root_anchors_on_its_business_date_from():
    condition = build_as_of_join_condition(_bitemporal("root"), _node(_business("child")))
    assert isinstance(condition, ComparisonOperation)
    assert isinstance(condition.right, Column) and condition.right.name == "d_from"


def test_business_date_and_processing_child_gets_both_axes():
    def both(name):
        return MilestonedTable(name, [], BusinessDateAndProcessingTemporalColumns(
            Column("bdate", "DATE"), Column("in_z", "TIMESTAMP"), Column("out_z", "TIMESTAMP")))
    assert build_as_of_join_condition(both("root"), _node(both("child"))) is not None


def test_non_milestoned_child_needs_no_condition():
    assert build_as_of_join_condition(_processing("root"), _node(Table("child", []))) is None


def test_an_ancestor_that_cannot_be_anchored_is_rejected_too():
    parent = _node(_business("mid"), name="Mid")
    leaf_join = JoinOperation.on_keys("Leaf", Table("leaf", []), Column("fk", "INT", _OWNER_MID), Column("id", "INT", _OWNER_LEAF), JoinKind.LEFT)
    view = View("v", "s", _processing("root"), [_alias("y", "leaf", JoinTreeNodeOperation(leaf_join, parent))])
    with pytest.raises(ViewDefinitionError, match="'Mid'"):
        check_view_joins(view)


def test_joins_read_only_through_group_by_are_still_checked():
    mid = _node(_business("child"))
    view = View("v", "s", _processing("root"), [_alias("x")],
                group_by=[ColumnWithJoin(Column("y", "VARCHAR", _OWNER_CHILD), mid)])
    with pytest.raises(ViewDefinitionError, match="no business date"):
        check_view_joins(view)


def test_rendering_refuses_a_view_whose_joins_fail_the_check():
    view = View("v", "s", _processing("root"), [_alias("y", "child", _node(_business("child")))])
    with pytest.raises(ViewDefinitionError, match="no business date"):
        view_sql_to_string(view)


def test_building_one_query_does_not_change_another_on_a_shared_join():
    from datafinder import StringAttribute
    from datafinder.sql_generator import query_sql_to_string
    from datafinder.sql_query_builder import build_query_specification
    from model.relational import NoOperation
    root, child = _processing("root"), _processing("child")
    node = _node(child)
    columns = [StringAttribute("Y", "y", "VARCHAR", _OWNER_CHILD, node)]

    def build(year):
        return build_query_specification(None, datetime.datetime(year, 6, 1, 12), columns, root, NoOperation())

    first = build(2021)
    second = build(2023)
    sql = query_sql_to_string(first, validate_sqlglot=False)
    assert "2021" in sql and "2023" not in sql
    assert node.join.filter is None
    assert "2023" in query_sql_to_string(second, validate_sqlglot=False)
