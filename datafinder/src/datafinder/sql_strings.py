"""The SQL string of a query, written from the class form of ``sql_query_builder``: the spelling of operators, literals, dates, intervals and
functions, an expression written out, and a SQL string written for the dialect of an engine (``sql_for_dialect``)."""
import decimal
import importlib
import re
import datetime
from typing import Any, cast
import sqlglot
import sqlglot.errors
from datafinder.pgvector_dialect import PgVector
from model.relational import RelationExistsOperation, Table, QueryExpression, UnionOperation, OrderedQuerySpecification, QuerySpecification, JoinOperation, TableAlias, NoOperation, ComparisonOperation, IsNullOperation, IsNotNullOperation, InOperation, NotInOperation, NotOperation, CaseOperation, LIKE_ESCAPE, LogicalOperator, LogicalOperation, RelationalOperationElement, ConstantOperation, ComparisonOperator, StringConstantOperation, DateConstantOperation, DateTimeConstantOperation, IntegerConstantOperation, FloatConstantOperation, BooleanConstantOperation, DecimalConstantOperation, AggregateOperation, AggregateOperator, SortOperation, SortDirection, CountAllOperation, ScalarFunction, ScalarFunctionOperation, VectorValue, DatePart, DateExtractOperation, DateTruncOperation, DateArithmeticOperation, DateDiffOperation, RecentDayOfWeekOperation, CurrentDateOperation, CurrentTimestampOperation, WindowFunctionOperation, WindowFunction, WindowSpecification, Alias, ArithmeticOperation, ArithmeticOperator, ConcatOperation, IntervalOperation, IntervalConstantOperation, JoinKind
from datafinder.sql_query_builder import TableAliasColumn, _column_type, _is_condition


_JOIN_WORDS = {JoinKind.INNER: 'INNER', JoinKind.LEFT: 'LEFT OUTER', JoinKind.RIGHT: 'RIGHT OUTER', JoinKind.FULL: 'FULL OUTER'}


def _join_word(kind: JoinKind) -> str:
    return ' ' + _JOIN_WORDS[kind] + ' JOIN '


def sql_format_datetime(value:datetime.datetime) -> str:
    # not strftime: on Linux %Y does not pad a year before 1000, so year 1 gives '1-01-01'
    return f"'{value.year:04d}-{value.month:02d}-{value.day:02d} {value.hour:02d}:{value.minute:02d}:{value.second:02d}'"


def sql_format_date(value:datetime.date) -> str:
    return f"'{value.year:04d}-{value.month:02d}-{value.day:02d}'"


LOGICAL_OPERATOR_STR = {
    LogicalOperator.AND: ' AND ',
    LogicalOperator.OR: ' OR '
}


COMPARISON_OPERATOR_STR = {
    ComparisonOperator.EQUAL: ' = ',
    ComparisonOperator.LESS_THAN: ' < ',
    ComparisonOperator.GREATER_THAN: ' > ',
    ComparisonOperator.LESS_THAN_OR_EQUAL_TO: ' <= ',
    ComparisonOperator.GREATER_THAN_OR_EQUAL_TO: ' >= ',
    ComparisonOperator.NOT_EQUAL: ' <> ',
    ComparisonOperator.LIKE: ' LIKE ',
    ComparisonOperator.NOT_LIKE: ' NOT LIKE ',
    ComparisonOperator.MATCHES: ' MATCHES ',
}


def needs_parentheses(parent: LogicalOperation, child: RelationalOperationElement) -> bool:
    """Whether ``child`` must be parenthesised where it is an operand of ``parent``.

    A logical operation nested in one with a different operator is parenthesised: OR inside AND would otherwise
    change meaning, and AND inside OR is easier to read. The same operator needs none, since AND and OR are
    associative, so a AND (b AND c) is a AND b AND c.
    """
    return isinstance(child, LogicalOperation) and child.operator != parent.operator


def logical_operator_string(op:LogicalOperator) -> str:
    return LOGICAL_OPERATOR_STR[op]


def comparison_operator_string(op:ComparisonOperator) -> str:
    return COMPARISON_OPERATOR_STR[op]


def sql_string_literal(value: str) -> str:
    """A string as a SQL literal: a quote inside it is doubled, so a value can never end the literal early."""
    return "'" + value.replace("'", "''") + "'"


def constant_value_string(op:ConstantOperation) -> str:
    if isinstance(op, StringConstantOperation):
        return sql_string_literal(op.value)
    elif isinstance(op, DateConstantOperation):
        return sql_format_date(op.value)
    elif isinstance(op, DateTimeConstantOperation):
        return sql_format_datetime(op.value)
    elif isinstance(op, IntegerConstantOperation):
        return str(op.value)
    elif isinstance(op, FloatConstantOperation):
        return str(op.value)
    elif isinstance(op, BooleanConstantOperation):
        return "TRUE" if op.value else "FALSE"
    elif isinstance(op, DecimalConstantOperation):
        return str(op.value)
    elif isinstance(op, CurrentDateOperation):
        return 'CURRENT_DATE'
    elif isinstance(op, CurrentTimestampOperation):
        return 'CURRENT_TIMESTAMP'
    elif isinstance(op, IntervalConstantOperation):
        return "INTERVAL '" + format(op.value.total_seconds(), 'f').rstrip('0').rstrip('.') + "' SECOND"
    else:
        raise ValueError


_PLAIN_IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]*$')


# The SQL the generator writes is Postgres SQL (which is ANSI SQL where ANSI has the construct). Every engine translates it to the SQL of
# its own database with sqlglot, reading it as this dialect.
SOURCE_DIALECT = "postgres"


_DIALECTS: dict[str, Any] = {"postgres": PgVector}
# The module of the engine that registers the dialect of a database, which is imported the first time SQL is written for that dialect, so that
# a view or a changelog written for Databricks is written as the Databricks engine writes it. An engine that is not installed is not needed.
_DIALECT_MODULES: dict[str, str] = {"databricks": "datafinder_databricks.databricks_engine", "spark": "datafinder_spark.spark_engine",
                                    "duckdb": "datafinder_duckdb.duckdb_dialect", "clickhouse": "datafinder_clickhouse.clickhouse_dialect"}


def register_dialect(name: str, dialect: Any) -> None:
    """Have ``sql_for_dialect`` write ``name`` with ``dialect`` (a sqlglot dialect) in place of sqlglot's own, as an engine needs it to."""
    _DIALECTS[name] = dialect


def sql_for_dialect(sql: str, dialect: str, identify: bool = False) -> str:
    """The generated SQL as ``dialect`` (a sqlglot dialect: ``duckdb``, ``databricks``, ...) spells it. ``identify`` quotes every identifier, for a database
    that reads a quoted name as it is written and an unquoted one in one case (PostgreSQL's lower, Oracle's upper), as the SQL quotes the names it gives."""
    if dialect not in _DIALECTS and dialect in _DIALECT_MODULES:
        try:
            importlib.import_module(_DIALECT_MODULES[dialect])  # registers the dialect
        except ImportError:
            pass  # the engine is not installed: sqlglot's own dialect
    return sqlglot.transpile(sql, read=PgVector, write=_DIALECTS.get(dialect, dialect), identify=identify)[0]


_DAY_NAMES = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')


def _days_between(start: str, end: str) -> str:
    """The days from one date to another, as the DAY of the interval between them: a date minus a date is the number of days in Postgres and DuckDB and an
    interval in Spark, but a difference of two timestamps is an interval in all of them, and ANSI's EXTRACT takes the DAY of an interval."""
    return f'EXTRACT(DAY FROM (CAST({end} AS TIMESTAMP) - CAST({start} AS TIMESTAMP)))'


def _date_diff_string(unit: DatePart, element: str, other: str) -> str:
    """The number of ``unit`` boundaries from ``element`` to ``other`` (a year is a change of year, a day a change of date, a week the start of a
    week, on a Monday, an hour a change of hour), as DuckDB's DATE_DIFF counts them for all but a week, in standard operators and EXTRACT, DATE_TRUNC and CAST, which Postgres and the other
    databases all have, where DATE_DIFF is DuckDB's own."""
    if unit in (DatePart.YEAR, DatePart.MONTH):
        a, b = f'CAST({element} AS DATE)', f'CAST({other} AS DATE)'
        years = f'(EXTRACT(YEAR FROM {b}) - EXTRACT(YEAR FROM {a}))'
        if unit == DatePart.YEAR:
            return years
        return f'({years} * 12 + EXTRACT(MONTH FROM {b}) - EXTRACT(MONTH FROM {a}))'
    if unit == DatePart.DAY:
        return _days_between(f'CAST({element} AS DATE)', f'CAST({other} AS DATE)')
    if unit == DatePart.WEEK:  # the Mondays between: the days from the Monday of one week to the Monday of the other, in weeks
        weeks = lambda date: f"CAST(DATE_TRUNC('week', CAST({date} AS DATE)) AS DATE)"  # noqa: E731
        return f'CAST({_days_between(weeks(element), weeks(other))} / 7 AS BIGINT)'
    if unit in (DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND):
        part, seconds = unit.value.lower(), {DatePart.HOUR: 3600, DatePart.MINUTE: 60, DatePart.SECOND: 1}[unit]
        return (f"CAST(EXTRACT(EPOCH FROM (DATE_TRUNC('{part}', CAST({other} AS TIMESTAMP)) - "
                f"DATE_TRUNC('{part}', CAST({element} AS TIMESTAMP)))) / {seconds} AS BIGINT)")
    raise ValueError(f"A difference between dates is counted in years, months, weeks, days, hours, minutes or seconds, not {unit.value}")


def _interval_string(n: int, unit: DatePart) -> str:
    """``INTERVAL '5' DAY`` in the units ANSI has (YEAR, MONTH, DAY, HOUR, MINUTE, SECOND): a week is 7 days and a microsecond a millionth of
    a second."""
    if unit == DatePart.WEEK:
        n, unit = n * 7, DatePart.DAY
    elif unit == DatePart.MICROSECOND:
        return "INTERVAL '" + format(decimal.Decimal(n).scaleb(-6), 'f') + "' SECOND"
    elif unit in (DatePart.QUARTER, DatePart.ISODOW, DatePart.DOY):
        raise ValueError(f"A length of time is not counted in {unit.value}")
    return "INTERVAL '" + str(n) + "' " + unit.value


def _vector_literal(vector: VectorValue) -> str:
    """A vector as pgvector has it: a list of numbers cast to ``VECTOR(n)``."""
    return 'CAST(ARRAY[' + ', '.join(repr(number) for number in vector.values) + f'] AS VECTOR({len(vector)}))'


def _column_reference(alias_name: str, column_name: str) -> str:
    """``t0.name``, with the column quoted when its name is not a plain identifier (``"First Name"``): a result's columns have the names
    it was asked to give them."""
    if _PLAIN_IDENTIFIER.match(column_name):
        return alias_name + '.' + column_name
    return alias_name + '."' + column_name.replace('"', '""') + '"'


def table_alias_column_string(tac: TableAliasColumn) -> str:
    return _column_reference(tac.table_alias.name, tac.column.name)


_AGGREGATE_SQL_NAMES = {
    AggregateOperator.AVERAGE: 'AVG',
}


_SCALAR_SQL_NAMES = {
    ScalarFunction.ABS:       'ABS',
    ScalarFunction.CEILING:   'CEILING',
    ScalarFunction.FLOOR:     'FLOOR',
    ScalarFunction.MOD:       'MOD',
    ScalarFunction.POWER:     'POWER',
    ScalarFunction.SQRT:      'SQRT',
    ScalarFunction.ROUND:     'ROUND',
    ScalarFunction.UPPER:     'UPPER',
    ScalarFunction.LOWER:     'LOWER',
    ScalarFunction.TRIM:      'TRIM',
    ScalarFunction.LTRIM:     'LTRIM',
    ScalarFunction.RTRIM:     'RTRIM',
    ScalarFunction.LENGTH:    'LENGTH',
    ScalarFunction.REVERSE:   'REVERSE',
    ScalarFunction.LEFT:      'LEFT',
    ScalarFunction.RIGHT:     'RIGHT',
    ScalarFunction.REPEAT:    'REPEAT',
    ScalarFunction.REPLACE:   'REPLACE',
    ScalarFunction.SUBSTRING: 'SUBSTRING',
    ScalarFunction.COALESCE:  'COALESCE',
    ScalarFunction.SIN:       'SIN',
    ScalarFunction.COS:       'COS',
    ScalarFunction.TAN:       'TAN',
    ScalarFunction.ASIN:      'ASIN',
    ScalarFunction.ACOS:      'ACOS',
    ScalarFunction.ATAN:      'ATAN',
    ScalarFunction.ATAN2:     'ATAN2',
    ScalarFunction.EXP:       'EXP',
    ScalarFunction.LOG:       'LN',
    ScalarFunction.COSINE_DISTANCE: 'COSINE_DISTANCE',  # pgvector's function of that name
    ScalarFunction.L2_DISTANCE:     'L2_DISTANCE',
    ScalarFunction.INNER_PRODUCT:   'INNER_PRODUCT',
}


_WINDOW_SQL_NAMES = {
    WindowFunction.ROW_NUMBER:  'ROW_NUMBER',
    WindowFunction.RANK:        'RANK',
    WindowFunction.DENSE_RANK:  'DENSE_RANK',
    WindowFunction.NTILE:       'NTILE',
    WindowFunction.LAG:         'LAG',
    WindowFunction.LEAD:        'LEAD',
    WindowFunction.FIRST_VALUE: 'FIRST_VALUE',
    WindowFunction.LAST_VALUE:  'LAST_VALUE',
    WindowFunction.CUME_DIST:   'CUME_DIST',
    WindowFunction.PERCENT_RANK:'PERCENT_RANK',
}


def _sort_suffix(sort: SortOperation) -> str:
    """`` ASC`` or `` DESC`` and where a missing value goes, written every time. The SQL is Postgres, where it is last when ascending and first
    when descending, and each engine it is translated for has its own default, so the sort says it: the same rows come in the same order
    on every engine."""
    return (' ASC' if sort.direction == SortDirection.ASC else ' DESC') + (' NULLS FIRST' if sort.nulls_first else ' NULLS LAST')


def _over(window: WindowSpecification | None, default: str = '') -> str:
    """The OVER clause that follows a function, with a space before it; ``default`` when the function has no window."""
    return ' ' + _window_spec_to_string(window) if window is not None else default


def _window_spec_to_string(window: WindowSpecification) -> str:
    parts = []
    if window.partition_by:
        parts.append('PARTITION BY ' + ', '.join(sql_operation_to_string(part) for part in window.partition_by))
    if window.order_by:
        parts.append('ORDER BY ' + ', '.join(
            sql_operation_to_string(sort.column) + _sort_suffix(sort)
            for sort in window.order_by
        ))
    return 'OVER (' + ' '.join(parts) + ')'


def _selected_constant_string(operation: ConstantOperation) -> str:
    """A constant in the select list. A bare quoted literal would come back as text, so dates are typed."""
    if isinstance(operation, DateTimeConstantOperation):
        return 'TIMESTAMP ' + constant_value_string(operation)
    if isinstance(operation, DateConstantOperation):
        return 'DATE ' + constant_value_string(operation)
    return constant_value_string(operation)


_ARITHMETIC_PRECEDENCE = {ArithmeticOperator.ADD: 1, ArithmeticOperator.SUBTRACT: 1,
                          ArithmeticOperator.MULTIPLY: 2, ArithmeticOperator.DIVIDE: 2}


def arithmetic_needs_parentheses(parent: ArithmeticOperation, child: RelationalOperationElement, on_right: bool) -> bool:
    """Whether ``child`` must be parenthesised as an operand of ``parent``: it binds more loosely than the parent, or
    it is the right operand of a - or / and binds equally (a - (b - c) is not a - b - c)."""
    if not isinstance(child, ArithmeticOperation):
        return False
    here, there = _ARITHMETIC_PRECEDENCE[parent.operator], _ARITHMETIC_PRECEDENCE[child.operator]
    return there < here or (there == here and on_right and parent.operator in (ArithmeticOperator.SUBTRACT,
                                                                                 ArithmeticOperator.DIVIDE))


def _operand_string(operation: RelationalOperationElement) -> str:
    return constant_value_string(operation) if isinstance(operation, ConstantOperation) \
        else sql_operation_to_string(operation)


def _in_operand_string(element: RelationalOperationElement) -> str:
    """What IN is of: a condition is bracketed, as a comparison and an AND are looser than IN."""
    sql = sql_condition_to_string(element)
    return '(' + sql + ')' if _is_condition(element) and not isinstance(element, (InOperation, NotInOperation)) else sql


def sql_condition_to_string(op: RelationalOperationElement) -> str:
    """A condition written as SQL, where it is a filter: a WHERE, a HAVING, a join's ON, a CASE's WHEN or a selected condition. Each column in it is
    a ``TableAliasColumn``, as the generator resolves them, and a constant is written as it is in a comparison, not typed as in a select list."""
    if isinstance(op, NoOperation):
        return ''
    elif isinstance(op, InOperation):
        return _in_operand_string(op.element) + ' IN (' + ', '.join(constant_value_string(v) for v in op.values) + ')'
    elif isinstance(op, NotInOperation):
        return _in_operand_string(op.element) + ' NOT IN (' + ', '.join(constant_value_string(v) for v in op.values) + ')'
    elif isinstance(op, NotOperation):
        return 'NOT (' + sql_condition_to_string(op.element) + ')'
    elif isinstance(op, IsNotNullOperation):
        return sql_condition_to_string(op.element) + ' IS NOT NULL'
    elif isinstance(op, IsNullOperation):
        return sql_condition_to_string(op.element) + ' IS NULL'
    elif isinstance(op, LogicalOperation):
        left_str = sql_condition_to_string(op.left)
        right_str = sql_condition_to_string(op.right)
        if needs_parentheses(op, op.left):
            left_str = '(' + left_str + ')'
        if needs_parentheses(op, op.right):
            right_str = '(' + right_str + ')'
        return left_str + logical_operator_string(op.operator) + right_str
    elif isinstance(op, ComparisonOperation) and op.operator == ComparisonOperator.MATCHES:
        return sql_condition_to_string(op.left) + ' ~ ' + sql_condition_to_string(op.right)
    elif isinstance(op, ComparisonOperation):
        sql = sql_condition_to_string(op.left) + comparison_operator_string(op.operator) + sql_condition_to_string(op.right)
        if op.operator in (ComparisonOperator.LIKE, ComparisonOperator.NOT_LIKE) \
                and isinstance(op.right, StringConstantOperation) and LIKE_ESCAPE in op.right.value:
            sql += " ESCAPE '" + LIKE_ESCAPE + "'"  # the pattern has a literal %, _ or escape character in it
        return sql
    elif isinstance(op, ConstantOperation):
        return constant_value_string(op)
    elif isinstance(op, RelationExistsOperation):
        assert isinstance(op.relation, TableAlias), f"An EXISTS is written once the relation it reads is an alias: {op.relation!r}"
        return 'EXISTS (SELECT 1 FROM ' + relation_string(op.relation) + ' AS ' + op.relation.name + ' WHERE ' + sql_condition_to_string(op.condition) + ')'
    elif _is_condition(op):
        raise TypeError(f"A condition is written once its columns and joins are resolved: {op!r}")
    else:
        return sql_operation_to_string(op)  # a column or an expression: written as in a select list


def _case_string(case: CaseOperation) -> str:
    """The CASE, its condition resolved: constants in its branches are written as they are in a comparison."""
    def branch(value: RelationalOperationElement) -> str:
        return constant_value_string(value) if isinstance(value, ConstantOperation) else sql_operation_to_string(value)
    sql = 'CASE WHEN ' + sql_condition_to_string(case.condition) + ' THEN ' + branch(case.then)
    if case.default is not None:
        sql += ' ELSE ' + branch(case.default)
    return sql + ' END'


def sql_operation_to_string(operation: RelationalOperationElement) -> str:
    if isinstance(operation, TableAliasColumn):
        return table_alias_column_string(operation)
    elif isinstance(operation, AggregateOperation) and operation.operator == AggregateOperator.COUNT_DISTINCT:
        return 'COUNT(DISTINCT ' + sql_operation_to_string(operation.element) + ')'
    elif isinstance(operation, AggregateOperation) and operation.operator == AggregateOperator.STRING_AGG:
        sql = 'STRING_AGG(' + sql_operation_to_string(operation.element) + ", '" + (operation.separator or '').replace("'", "''") + "'"
        if operation.order_by:
            sql += ' ORDER BY ' + ', '.join(
                sql_operation_to_string(s.column) + _sort_suffix(s)
                for s in operation.order_by)
        sql += ')'
        return sql + _over(operation.window)
    elif isinstance(operation, AggregateOperation) and operation.operator in (AggregateOperator.PERCENTILE_CONT, AggregateOperator.PERCENTILE_DISC):
        # ANSI's ordered-set aggregate: the fraction is the argument, and the values it is taken from are ordered in the group. A continuous
        # percentile interpolates, so it takes the values as floating point
        values = sql_operation_to_string(operation.element)
        if operation.operator == AggregateOperator.PERCENTILE_CONT:
            values = f'CAST({values} AS DOUBLE PRECISION)'
        function = 'PERCENTILE_CONT' if operation.operator == AggregateOperator.PERCENTILE_CONT else 'PERCENTILE_DISC'
        return f"{function}({operation.fraction!r}) WITHIN GROUP (ORDER BY {values} {'DESC' if operation.from_largest else 'ASC'})"
    elif isinstance(operation, AggregateOperation):
        fn = _AGGREGATE_SQL_NAMES.get(operation.operator, operation.operator.name)
        sql = fn + '(' + sql_operation_to_string(operation.element) + ')'
        return sql + _over(operation.window)
    elif isinstance(operation, WindowFunctionOperation):
        fn = _WINDOW_SQL_NAMES[operation.function]
        parts = []
        if operation.element is not None:
            parts.append(sql_operation_to_string(operation.element))
        if operation.second_arg is not None:
            parts.append(str(operation.second_arg))
        parts.extend(_extra_arg_sql(arg) for arg in operation.extra_args)
        sql = fn + '(' + ', '.join(parts) + ')'
        return sql + _over(operation.window, ' OVER ()')
    elif isinstance(operation, ScalarFunctionOperation) and operation.function == ScalarFunction.DAY_NAME:
        # the name of the day is spelled out, as there is no standard function for it
        whens = ' '.join(f"WHEN {number} THEN '{name}'" for number, name in enumerate(_DAY_NAMES, 1))
        return f'CASE EXTRACT(ISODOW FROM {sql_operation_to_string(operation.element)}) {whens} END'
    elif isinstance(operation, ScalarFunctionOperation):
        fn = _SCALAR_SQL_NAMES[operation.function]
        parts = [sql_operation_to_string(operation.element)]
        if operation.second_arg is not None:
            parts.append(str(operation.second_arg))
        parts.extend(_extra_arg_sql(arg) for arg in operation.extra_args)
        sql = fn + '(' + ', '.join(parts) + ')'
        return f'CAST({sql} AS {operation.cast})' if operation.cast else sql
    elif isinstance(operation, DateExtractOperation):
        return 'EXTRACT(' + operation.part.value + ' FROM ' + sql_operation_to_string(operation.element) + ')'
    elif isinstance(operation, RecentDayOfWeekOperation):
        date = 'CAST(' + sql_operation_to_string(operation.element) + ' AS DATE)'
        # the days back to that day of the week: 0 to 6 on or before the date, 1 to 7 before it
        back = f'((EXTRACT(ISODOW FROM {date}) - {operation.day.value} + {7 if operation.inclusive else 6}) % 7' + ('' if operation.inclusive else ' + 1') + ')'
        return f'({date} - CAST({back} AS INTEGER))'
    elif isinstance(operation, DateTruncOperation):
        return "CAST(DATE_TRUNC('" + operation.part.value.lower() + "', " + sql_operation_to_string(operation.element) + ') AS DATE)'
    elif isinstance(operation, DateArithmeticOperation):
        op = '+' if operation.is_add else '-'
        moved = sql_operation_to_string(operation.element) + ' ' + op + ' ' + _interval_string(operation.n, operation.unit)
        if _column_type(operation.element).upper() == 'DATE':
            return f'CAST({moved} AS DATE)'  # a date moved by days, months or years is a date: DuckDB and Postgres make it a timestamp at midnight
        return moved
    elif isinstance(operation, DateDiffOperation):
        if isinstance(operation.other, RelationalOperationElement):
            other_sql = sql_operation_to_string(operation.other)
        elif isinstance(operation.other, datetime.datetime):
            other_sql = sql_format_datetime(operation.other)
        else:
            other_sql = sql_format_date(operation.other)
        return _date_diff_string(operation.unit, sql_operation_to_string(operation.element), other_sql)
    elif isinstance(operation, CountAllOperation):
        return 'COUNT(*)'
    elif isinstance(operation, ConstantOperation):
        return _selected_constant_string(operation)
    elif isinstance(operation, ConcatOperation):
        return ' || '.join(_operand_string(part) for part in operation.parts)
    elif isinstance(operation, IntervalOperation):  # the datetimes are typed, as a select list's constants are
        return sql_operation_to_string(operation.left) + ' - ' + sql_operation_to_string(operation.right)
    elif isinstance(operation, ArithmeticOperation):
        left = _operand_string(operation.left)
        right = _operand_string(operation.right)
        if arithmetic_needs_parentheses(operation, operation.left, False):
            left = '(' + left + ')'
        if arithmetic_needs_parentheses(operation, operation.right, True):
            right = '(' + right + ')'
        return left + ' ' + operation.operator.value + ' ' + right
    elif isinstance(operation, QuerySpecification):  # a query of one column is a value: the scalar subquery of an aggregate
        assert len(operation.columns) == 1, "A query is a value when it has one column"
        return '(' + query_to_string(operation) + ')'
    elif isinstance(operation, CaseOperation):
        return _case_string(operation)
    elif _is_condition(operation):  # a condition in an expression, or selected as a column
        return sql_condition_to_string(operation)
    elif isinstance(operation, Alias):
        return sql_operation_to_string(operation.element) + ' AS "' + operation.name + '"'
    else:
        raise TypeError(operation)


def _extra_arg_sql(arg) -> str:
    """An extra argument of a function, written as a literal: a string quoted, a vector as the engine's vector literal, a number as it is."""
    if isinstance(arg, str):
        return sql_string_literal(arg)
    return _vector_literal(arg) if isinstance(arg, VectorValue) else str(arg)


# --- a query ------------------------------------------------------------------------------------------------------------------------


def relation_string(alias: TableAlias) -> str:
    """What follows FROM or JOIN: the name of a table, or the query (or the union of two queries) that the alias is of, in brackets."""
    relation = alias.relation
    if isinstance(relation, Table):
        return relation.qualified_name
    assert isinstance(relation, QueryExpression), f"Not a relation to read from: {relation!r}"
    return '(' + _query_expression_string(relation) + ')'


def _query_expression_string(relation: QueryExpression) -> str:
    """A query as SQL, or a union: its two sides."""
    if isinstance(relation, UnionOperation):
        return _union_side_string(relation.left) + (' UNION ALL ' if relation.all else ' UNION ') + _union_side_string(relation.right)
    assert isinstance(relation, QuerySpecification)
    return query_to_string(relation)


def _union_side_string(side: QueryExpression) -> str:
    """One side of a union: in brackets if it has an ORDER BY, a row limit or an offset, as SQL needs for them to belong to that side and not to
    the whole union."""
    sql = _query_expression_string(side)
    if isinstance(side, OrderedQuerySpecification) and (side.order_by or side.limit is not None or side.offset):
        return '(' + sql + ')'
    return sql


def join_string(join: JoinOperation, relation_sql: str) -> str:
    """``LEFT OUTER JOIN <relation> AS t1 ON (<condition> [AND <filter>])``, for a join whose target is an alias and whose condition is resolved."""
    assert isinstance(join.target, TableAlias), f"A join is written against the alias of its relation: {join.target!r}"
    on_filter = sql_condition_to_string(join.filter) if join.filter is not None else ''
    return _join_word(join.kind) + relation_sql + ' AS ' + join.target.name + ' ON (' + sql_condition_to_string(join.operation) \
        + (' AND ' + on_filter if on_filter else '') + ')'


def _sort_string(sort: SortOperation) -> str:
    """What a sort orders by: a column or an expression, or by its name a column of the select (an ``Alias``, as a literal in ORDER BY is not a
    column: a number is a position)."""
    if isinstance(sort.column, Alias):
        return '"' + sort.column.name.replace('"', '""') + '"' + _sort_suffix(sort)
    return sql_operation_to_string(sort.column) + _sort_suffix(sort)


def query_to_string(query: QuerySpecification) -> str:
    """A query as SQL. The query is resolved: its columns, filter, grouping, having and sorts are expressions whose columns are ``TableAliasColumn``s
    (each read under the alias of its table), its ``table`` and the targets of its ``joins`` are aliases, and a relation that is not a table is a query
    or a union that is resolved the same way. ``plan_query`` (``sql_planner``) resolves a query that a finder asked for into such a query."""
    ordered = isinstance(query, OrderedQuerySpecification)
    assert query.table is None or isinstance(query.table, TableAlias), f"A resolved query reads from an alias: {query.table!r}"
    sql = ('SELECT DISTINCT ' if query.distinct else 'SELECT ') + ','.join(sql_operation_to_string(column) for column in query.columns)
    sql += ' FROM ' + (relation_string(query.table) + ' AS ' + query.table.name if query.table is not None else '')
    sql += ''.join(join_string(join, relation_string(cast(TableAlias, join.target))) for join in query.joins)
    where = sql_condition_to_string(query.filter)
    if where:
        sql += ' WHERE ' + where
    if query.group_by:
        sql += ' GROUP BY ' + ', '.join(sql_operation_to_string(group) for group in query.group_by)
    having = sql_condition_to_string(query.having) if query.having is not None else ''
    if having:
        sql += ' HAVING ' + having
    if isinstance(query, OrderedQuerySpecification):
        if query.order_by:
            sql += ' ORDER BY ' + ', '.join(_sort_string(sort) for sort in query.order_by)
        if query.limit is not None:
            sql += ' LIMIT ' + str(query.limit)
        if query.offset is not None:
            sql += ' OFFSET ' + str(query.offset)
    return sql
