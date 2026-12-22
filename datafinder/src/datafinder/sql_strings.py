"""The SQL string of a query, written from the class form of ``sql_query_builder``: the spelling of operators, literals, dates, intervals and
functions, an expression written out, and a SQL string written for the dialect of an engine (``sql_for_dialect``)."""
import decimal
import re
import datetime
from functools import singledispatch
from typing import Sequence, cast
import sqlglot
import sqlglot.errors
from sqlglot.dialects.dialect import Dialect
from datafinder.source_dialect import GeneratedSql
from model.relational import _value_operand, Operation, RelationExistsOperation, Table, QueryExpression, UnionOperation, OrderedQuerySpecification, QuerySpecification, JoinOperation, TableAlias, NoOperation, ComparisonOperation, IsNullOperation, IsNotNullOperation, InOperation, NotInOperation, NotOperation, CaseOperation, LIKE_ESCAPE, LogicalOperator, LogicalOperation, RelationalOperationElement, ComparisonOperator, StringConstantOperation, DateConstantOperation, DateTimeConstantOperation, IntegerConstantOperation, DoubleConstantOperation, BooleanConstantOperation, DecimalConstantOperation, IntegerFunctionOperation, DecimalFunctionOperation, AggregateOperation, AggregateOperator, SortOperation, SortDirection, CountAllOperation, ScalarFunction, ScalarFunctionOperation, VectorValue, DatePart, DateExtractOperation, DateTruncOperation, DateArithmeticOperation, DateDiffOperation, RecentDayOfWeekOperation, CurrentDateOperation, CurrentTimestampOperation, WindowFunctionOperation, WindowFunction, WindowSpecification, Alias, ArithmeticOperation, ArithmeticOperator, ConcatOperation, IntervalOperation, IntervalConstantOperation, JoinKind
from datafinder.sql_query_builder import TableAliasColumn, _column_type, _is_condition


_JOIN_WORDS = {JoinKind.INNER: 'INNER', JoinKind.LEFT: 'LEFT OUTER', JoinKind.RIGHT: 'RIGHT OUTER', JoinKind.FULL: 'FULL OUTER'}


def sql_format_datetime(value:datetime.datetime) -> str:
    # not strftime: on Linux %Y does not pad a year before 1000, so year 1 gives '1-01-01'
    fraction = f".{value.microsecond:06d}" if value.microsecond else ""  # only when there is one, so a time of whole seconds is written as it always was
    return f"'{value.year:04d}-{value.month:02d}-{value.day:02d} {value.hour:02d}:{value.minute:02d}:{value.second:02d}{fraction}'"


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
    ComparisonOperator.REGEX_SEARCH: ' REGEX_SEARCH ',
}


def needs_parentheses(parent: LogicalOperation, child: RelationalOperationElement) -> bool:
    """Whether ``child`` must be parenthesised where it is an operand of ``parent``.

    A logical operation nested in one with a different operator is parenthesised: OR inside AND would otherwise
    change meaning, and AND inside OR is easier to read. The same operator needs none, since AND and OR are
    associative, so a AND (b AND c) is a AND b AND c.
    """
    return isinstance(child, LogicalOperation) and child.operator != parent.operator


def sql_string_literal(value: str) -> str:
    """A string as a SQL literal: a quote inside it is doubled, so a value can never end the literal early."""
    return "'" + value.replace("'", "''") + "'"


_PLAIN_IDENTIFIER = re.compile(r'[A-Za-z_][A-Za-z0-9_]*$')


# The SQL the generator writes is Postgres SQL (which is ANSI SQL where ANSI has the construct). Every engine translates it to the SQL of
# its own database with sqlglot, reading it as this dialect.
SOURCE_DIALECT = "postgres"


def sql_for_dialect(sql: str, dialect: 'str | type[Dialect]', identify: bool = False) -> str:
    """The generated SQL as ``dialect`` spells it: a sqlglot dialect, by name (``snowflake``) or as the class an engine defines for its database, which is
    where the fixes of a database are. ``identify`` quotes every identifier, for a database that reads a quoted name as it is written and an unquoted one
    in one case (PostgreSQL's lower, Oracle's upper), as the SQL quotes the names it gives."""
    return sqlglot.transpile(sql, read=GeneratedSql, write=dialect, identify=identify)[0]


_DAY_NAMES = ('Monday', 'Tuesday', 'Wednesday', 'Thursday', 'Friday', 'Saturday', 'Sunday')


# --- the constructs that more than one kind of node writes: a function that has the same syntax wherever it is used ----------------------


def _cast(sql: str, sql_type: str) -> str:
    return f'CAST({sql} AS {sql_type})'


def _extract(part: str, sql: str) -> str:
    return f'EXTRACT({part} FROM {sql})'


def _date_trunc(part: str, sql: str) -> str:
    return f"DATE_TRUNC('{part}', {sql})"


def _interval_literal(amount: str, unit: str) -> str:
    return f"INTERVAL '{amount}' {unit}"


def _call(function: str, *arguments: str) -> str:
    """``function(argument, ...)``."""
    return function + '(' + ', '.join(arguments) + ')'


def _case(operand: str | None, whens: Sequence[tuple[str, str]], default: str | None) -> str:
    """``CASE [operand] WHEN <when> THEN <then> ... [ELSE <default>] END``: searched when there is no operand, simple when there is one."""
    return 'CASE' + (' ' + operand if operand is not None else '') + ''.join(f' WHEN {when} THEN {then}' for when, then in whens) \
        + (' ELSE ' + default if default is not None else '') + ' END'


def _order_by(items: Sequence[SortOperation | str]) -> str:
    """``ORDER BY`` and what is ordered by: sorts, or what has been written as one (a percentile's values)."""
    return 'ORDER BY ' + ', '.join(item if isinstance(item, str) else to_sql_string(item) for item in items)


def _column_reference(alias_name: str, column_name: str) -> str:
    """``t0.name``, with the column quoted when its name is not a plain identifier (``"First Name"``): a result's columns have the names
    it was asked to give them."""
    if _PLAIN_IDENTIFIER.match(column_name):
        return alias_name + '.' + column_name
    return alias_name + '."' + column_name.replace('"', '""') + '"'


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


def _over(window: WindowSpecification | None, always: bool = False) -> str:
    """The OVER clause that follows a function, with a space before it: nothing when the function has no window, unless a window function, which is
    over all the rows (``OVER ()``) when it has none."""
    if window is None:
        window = WindowSpecification() if always else None
    return ' ' + to_sql_string(window) if window is not None else ''



_ARITHMETIC_PRECEDENCE = {ArithmeticOperator.ADD: 1, ArithmeticOperator.SUBTRACT: 1,
                          ArithmeticOperator.MULTIPLY: 2, ArithmeticOperator.DIVIDE: 2}


# --- an expression, a condition or a literal: one function for each kind of node, each writing its parts by calling this one -------------


@singledispatch
def to_sql_string(node: object, as_operand: bool = False) -> str:
    """A resolved node of the class form as SQL: the handler of its kind writes it, and writes what it is made of by calling this again, so a
    condition, an expression and a literal are all written the same way. ``as_operand`` is for what is compared, combined or chosen between
    (the operands of a comparison, an arithmetic, a ``||``, an IN, a CASE): a date there is a bare quoted literal, where in a select list,
    in a function's argument or a grouping it is typed (``DATE '2020-01-01'``), as a bare quoted literal would come back as text."""
    if isinstance(node, RelationalOperationElement) and _is_condition(node):
        raise TypeError(f"A condition is written once its columns and joins are resolved: {node!r}")
    raise TypeError(f"Not something that is written as SQL: {node!r}")


def _operand(node: RelationalOperationElement) -> str:
    return to_sql_string(node, as_operand=True)


@to_sql_string.register(NoOperation)
def _no_operation(node: NoOperation, as_operand: bool = False) -> str:
    return ''


@to_sql_string.register(TableAliasColumn)
def _table_alias_column(node: TableAliasColumn, as_operand: bool = False) -> str:
    return _column_reference(node.table_alias.name, node.column.name)


@to_sql_string.register(StringConstantOperation)
def _string_constant(node: StringConstantOperation, as_operand: bool = False) -> str:
    return sql_string_literal(node.value)


@to_sql_string.register(DateConstantOperation)
@to_sql_string.register(DateTimeConstantOperation)
def _date_constant(node: DateConstantOperation | DateTimeConstantOperation, as_operand: bool = False) -> str:
    sql_type, literal = ('TIMESTAMP', sql_format_datetime(node.value)) if isinstance(node, DateTimeConstantOperation) else ('DATE', sql_format_date(node.value))
    return literal if as_operand else sql_type + ' ' + literal


@to_sql_string.register(IntegerConstantOperation)
@to_sql_string.register(DoubleConstantOperation)
def _number_constant(node: IntegerConstantOperation | DoubleConstantOperation, as_operand: bool = False) -> str:
    return str(node.value)


@to_sql_string.register(DecimalConstantOperation)
def _decimal_constant(node: DecimalConstantOperation, as_operand: bool = False) -> str:
    """A decimal is written as the DECIMAL it is, from its digits as text: a bare ``0.05`` is a double in ClickHouse, which makes a sum with a decimal column a double."""
    if not isinstance(node.value, decimal.Decimal) or not node.value.is_finite():
        return str(node.value)  # a whole number that a decimal column is compared with, as it is written
    sign, digits, exponent = node.value.as_tuple()
    assert isinstance(exponent, int)
    scale = max(-exponent, 0)
    precision = max(len(digits) + max(exponent, 0), scale, 1)
    return f"CAST('{node.value:f}' AS DECIMAL({precision}, {scale}))"


@to_sql_string.register(BooleanConstantOperation)
def _boolean_constant(node: BooleanConstantOperation, as_operand: bool = False) -> str:
    return "TRUE" if node.value else "FALSE"


@to_sql_string.register(CurrentDateOperation)
def _current_date(node: CurrentDateOperation, as_operand: bool = False) -> str:
    return 'CURRENT_DATE'


@to_sql_string.register(CurrentTimestampOperation)
def _current_timestamp(node: CurrentTimestampOperation, as_operand: bool = False) -> str:
    return 'CURRENT_TIMESTAMP'


@to_sql_string.register(IntervalConstantOperation)
def _interval_constant(node: IntervalConstantOperation, as_operand: bool = False) -> str:
    return _interval_literal(format(node.value.total_seconds(), 'f').rstrip('0').rstrip('.'), 'SECOND')


@to_sql_string.register(LogicalOperation)
def _logical(node: LogicalOperation, as_operand: bool = False) -> str:
    left, right = _operand(node.left), _operand(node.right)
    if needs_parentheses(node, node.left):
        left = '(' + left + ')'
    if needs_parentheses(node, node.right):
        right = '(' + right + ')'
    return left + LOGICAL_OPERATOR_STR[node.operator] + right


@to_sql_string.register(NotOperation)
def _not(node: NotOperation, as_operand: bool = False) -> str:
    return 'NOT (' + _operand(node.element) + ')'


@to_sql_string.register(IsNotNullOperation)
def _is_not_null(node: IsNotNullOperation, as_operand: bool = False) -> str:
    return _operand(node.element) + ' IS NOT NULL'


@to_sql_string.register(IsNullOperation)
def _is_null(node: IsNullOperation, as_operand: bool = False) -> str:
    return _operand(node.element) + ' IS NULL'


@to_sql_string.register(InOperation)
@to_sql_string.register(NotInOperation)
def _in(node: InOperation | NotInOperation, as_operand: bool = False) -> str:
    element = _operand(node.element)
    if _is_condition(node.element) and not isinstance(node.element, (InOperation, NotInOperation)):
        element = '(' + element + ')'  # a comparison and an AND are looser than IN
    return element + (' NOT IN (' if isinstance(node, NotInOperation) else ' IN (') + ', '.join(_operand(value) for value in node.values) + ')'


def _side(node: RelationalOperationElement) -> str:
    """A side of a comparison. A comparison that is a side of another (a boolean column = a comparison) is in brackets, as ``a = b > 2`` would not be read as ``a = (b > 2)``."""
    return '(' + to_sql_string(node) + ')' if isinstance(node, ComparisonOperation) else _operand(node)


@to_sql_string.register(ComparisonOperation)
def _comparison(node: ComparisonOperation, as_operand: bool = False) -> str:
    if node.operator == ComparisonOperator.REGEX_SEARCH:
        return _operand(node.left) + ' ~ ' + _operand(node.right)
    sql = _side(node.left) + COMPARISON_OPERATOR_STR[node.operator] + _side(node.right)
    if node.operator in (ComparisonOperator.LIKE, ComparisonOperator.NOT_LIKE) \
            and isinstance(node.right, StringConstantOperation) and (LIKE_ESCAPE in node.right.value or '\\' in node.right.value):
        # the pattern has a literal %, _ or escape character in it, or a backslash, which ClickHouse, Spark and PostgreSQL take for an escape unless one is named
        sql += " ESCAPE '" + LIKE_ESCAPE + "'"
    return sql


@to_sql_string.register(RelationExistsOperation)
def _relation_exists(node: RelationExistsOperation, as_operand: bool = False) -> str:
    assert isinstance(node.relation, TableAlias), f"An EXISTS is written once the relation it reads is an alias: {node.relation!r}"
    return 'EXISTS (' + _select_string('1', node.relation, [], _operand(node.condition)) + ')'


@to_sql_string.register(WindowSpecification)
def _window_specification(node: WindowSpecification, as_operand: bool = False) -> str:
    parts = []
    if node.partition_by:
        parts.append('PARTITION BY ' + ', '.join(to_sql_string(part) for part in node.partition_by))
    if node.order_by:
        parts.append(_order_by(node.order_by))
    return 'OVER (' + ' '.join(parts) + ')'


@to_sql_string.register(SortOperation)
def _sort(node: SortOperation, as_operand: bool = False) -> str:
    """What is sorted by, then ASC or DESC and where a missing value goes, written every time. The SQL is Postgres, where it is last when ascending and
    first when descending, and each engine it is translated for has its own default, so the sort says it: the same rows come in the same order on every
    engine. A column of the select (an ``Alias``) is sorted by its name, as a literal in ORDER BY is not a column: a number is a position."""
    what = '"' + node.column.name.replace('"', '""') + '"' if isinstance(node.column, Alias) else to_sql_string(node.column)
    return what + (' ASC' if node.direction == SortDirection.ASC else ' DESC') + (' NULLS FIRST' if node.nulls_first else ' NULLS LAST')


@to_sql_string.register(CaseOperation)
def _case_operation(node: CaseOperation, as_operand: bool = False) -> str:
    return _case(None, [(_operand(node.condition), _operand(node.then))], _operand(node.default) if node.default is not None else None)


@to_sql_string.register(Alias)
def _alias(node: Alias, as_operand: bool = False) -> str:
    return to_sql_string(node.element) + ' AS "' + node.name + '"'


@to_sql_string.register(CountAllOperation)
def _count_all(node: CountAllOperation, as_operand: bool = False) -> str:
    return _call('COUNT', '*')


@to_sql_string.register(AggregateOperation)
def _aggregate(node: AggregateOperation, as_operand: bool = False) -> str:
    element = to_sql_string(node.element)
    if node.operator == AggregateOperator.COUNT_DISTINCT:
        return _call('COUNT', 'DISTINCT ' + element)
    if node.operator == AggregateOperator.STRING_AGG:
        sql = 'STRING_AGG(' + element + ", '" + (node.separator or '').replace("'", "''") + "'"
        if node.order_by:
            sql += ' ' + _order_by(node.order_by)
        return sql + ')' + _over(node.window)
    if node.operator in (AggregateOperator.PERCENTILE_CONT, AggregateOperator.PERCENTILE_DISC):
        # ANSI's ordered-set aggregate: the fraction is the argument, and the values it is taken from are ordered in the group. A continuous
        # percentile interpolates, so it takes the values as floating point
        if node.operator == AggregateOperator.PERCENTILE_CONT:
            element = _cast(element, 'DOUBLE PRECISION')
        function = 'PERCENTILE_CONT' if node.operator == AggregateOperator.PERCENTILE_CONT else 'PERCENTILE_DISC'
        direction = 'DESC' if node.from_largest else 'ASC'
        return f"{_call(function, repr(node.fraction))} WITHIN GROUP ({_order_by([f'{element} {direction}'])})"
    sql = _call(_AGGREGATE_SQL_NAMES.get(node.operator, node.operator.name), element) + _over(node.window)
    if node.operator in (AggregateOperator.BOOL_AND, AggregateOperator.BOOL_OR):
        # all of nothing is true and any of nothing is false, the identities of AND and OR (as Python's all([]) and any([]) are): SQL's BOOL_AND and BOOL_OR leave a missing
        # value out, and give NULL for a group with no other, or no rows
        return _call('COALESCE', sql, 'TRUE' if node.operator == AggregateOperator.BOOL_AND else 'FALSE')
    return sql


@to_sql_string.register(WindowFunctionOperation)
def _window_function(node: WindowFunctionOperation, as_operand: bool = False) -> str:
    parts = []
    if node.element is not None:
        parts.append(to_sql_string(node.element))
    if node.second_arg is not None:
        parts.append(str(node.second_arg))
    parts.extend(_extra_arg_sql(arg) for arg in node.extra_args)
    return _call(_WINDOW_SQL_NAMES[node.function], *parts) + _over(node.window, always=True)


def _euclidean_mod(value: str, divisor: int) -> str:
    """The modulo as it is defined in mathematics, never negative and less than the divisor (``-7 mod 3`` is 2, as Python's ``%`` has it for a positive divisor
    and as Legend's ``mod`` does): SQL's MOD takes the sign of the dividend, so the remainder (between minus the divisor and the divisor) is brought into
    range by adding the divisor and taking the remainder again. The divisor's sign does not matter: the result is the same for 3 and -3."""
    return _call('MOD', _call('MOD', value, str(divisor)) + f' + {divisor}', str(divisor))


def _round_half_even(node: ScalarFunctionOperation) -> str:
    """Round to ``second_arg`` decimal places (none, if omitted), a value halfway between two numbers to the even one (``round(2.5)`` is 2 and ``round(3.5)`` is 4), as
    Python, IEEE 754 and Legend do. SQL's ROUND takes it away from zero (and PostgreSQL's takes a double to the even one but a decimal away from zero), and what
    rounds to the even one is not spelled the same in the databases that have it (ROUND_EVEN, BROUND, ROUNDBANKERS), so it is written with FLOOR, which they all have:
    the value scaled to a whole number of places, ``s``, is rounded up, ``n = FLOOR(s + 0.5)``, and a tie (``s`` a half more than a whole number) whose ``n`` is odd goes
    one down instead."""
    places = int(node.second_arg or 0)
    value = _operand(node.element)
    # a node with a cast is a float rounded to an integer (``round()`` of a double), whose input is not an integer
    integer, decimal = isinstance(node, IntegerFunctionOperation) and not node.cast, isinstance(node, DecimalFunctionOperation)
    if integer and places >= 0:  # a whole number has no places after the point to round
        return value
    scale = 10 ** abs(places)
    # a decimal stays a decimal, with decimal literals: some databases read a fraction as a float, and DuckDB divides a decimal to a double
    literal = (lambda text, digits: f"CAST('{text}' AS DECIMAL({digits}, {digits}))") if decimal else (lambda text, digits: text)
    half = literal('0.5', 1)
    if integer:  # the places before the point: through a double, which holds a whole number up to 2^53 exactly, as the integer division would truncate
        scaled = f"({_cast(value, 'DOUBLE PRECISION')} / {scale})"
    elif places == 0:
        scaled = value
    elif places > 0:
        scaled = f"({value} * {scale})"
    else:
        scaled = f"({value} * {literal('0.' + '0' * (-places - 1) + '1', -places)})" if decimal else f"({value} / {scale})"
    up = f"FLOOR({scaled} + {half})"
    even = f"({up} - {_case(None, [(f'{scaled} - FLOOR({scaled}) = {half} AND FLOOR({up} * {half}) * 2 <> {up}', '1')], '0')})"
    if places > 0:
        return f"({even} * {literal('0.' + '0' * (places - 1) + '1', places)})" if decimal else f"({even} / {scale})"
    if places < 0:
        return _cast(f"({even} * {scale})", 'BIGINT') if integer else f"({even} * {scale})"
    return even


@to_sql_string.register(ScalarFunctionOperation)
def _scalar_function(node: ScalarFunctionOperation, as_operand: bool = False) -> str:
    if node.function == ScalarFunction.DAY_NAME:
        # the name of the day is spelled out, as there is no standard function for it
        return _case(_extract('ISODOW', to_sql_string(node.element)), [(str(number), f"'{name}'") for number, name in enumerate(_DAY_NAMES, 1)], None)
    if node.function == ScalarFunction.MOD and isinstance(node.second_arg, int) and node.second_arg != 0:
        return _euclidean_mod(_operand(node.element), abs(node.second_arg))
    if node.function == ScalarFunction.ROUND and not node.extra_args:
        rounded = _round_half_even(node)
        return _cast(rounded, node.cast) if node.cast else rounded
    parts = [to_sql_string(node.element)]
    if node.second_arg is not None:
        parts.append(str(node.second_arg))
    parts.extend(_extra_arg_sql(arg) for arg in node.extra_args)
    sql = _call(_SCALAR_SQL_NAMES[node.function], *parts)
    return _cast(sql, node.cast) if node.cast else sql


@to_sql_string.register(DateExtractOperation)
def _date_extract(node: DateExtractOperation, as_operand: bool = False) -> str:
    sql = _extract(node.part.value, to_sql_string(node.element))
    if node.part == DatePart.MICROSECOND:
        sql += ' % 1000000'  # DuckDB and PostgreSQL count the microseconds of the seconds as well, MySQL only those after the second: the part after it in each
    return sql


@to_sql_string.register(RecentDayOfWeekOperation)
def _recent_day_of_week(node: RecentDayOfWeekOperation, as_operand: bool = False) -> str:
    date = _cast(to_sql_string(node.element), 'DATE')
    # the days back to that day of the week: 0 to 6 on or before the date, 1 to 7 before it
    back = f'(({_extract("ISODOW", date)} - {node.day.value} + {7 if node.inclusive else 6}) % 7' + ('' if node.inclusive else ' + 1') + ')'
    return f'({date} - {_cast(back, "INTEGER")})'


@to_sql_string.register(DateTruncOperation)
def _date_trunc_operation(node: DateTruncOperation, as_operand: bool = False) -> str:
    return _cast(_date_trunc(node.part.value.lower(), to_sql_string(node.element)), 'DATE')


@to_sql_string.register(DateArithmeticOperation)
def _date_arithmetic(node: DateArithmeticOperation, as_operand: bool = False) -> str:
    op = (ArithmeticOperator.ADD if node.is_add else ArithmeticOperator.SUBTRACT).value
    n, unit = node.n, node.unit
    if unit == DatePart.WEEK:  # a length of time in the units ANSI has (YEAR, MONTH, DAY, HOUR, MINUTE, SECOND): a week is 7 days
        n, unit = n * 7, DatePart.DAY
    if unit in (DatePart.QUARTER, DatePart.ISODOW, DatePart.DOY):
        raise ValueError(f"A length of time is not counted in {unit.value}")
    length = _interval_literal(format(decimal.Decimal(n).scaleb(-6), 'f'), 'SECOND') if unit == DatePart.MICROSECOND \
        else _interval_literal(str(n), unit.value)
    moved = to_sql_string(node.element) + ' ' + op + ' ' + length
    if _column_type(node.element).upper() == 'DATE':
        return _cast(moved, 'DATE')  # a date moved by days, months or years is a date: DuckDB and Postgres make it a timestamp at midnight
    return moved


@to_sql_string.register(DateDiffOperation)
def _date_diff(node: DateDiffOperation, as_operand: bool = False) -> str:
    """The number of ``unit`` boundaries from the element to the other (a year is a change of year, a day a change of date, a week the start of a
    week, on a Monday, an hour a change of hour), as DuckDB's DATE_DIFF counts them for all but a week, in standard operators and EXTRACT, DATE_TRUNC and
    CAST, which Postgres and the other databases all have, where DATE_DIFF is DuckDB's own."""
    if isinstance(node.other, RelationalOperationElement):
        other = to_sql_string(node.other)
    elif isinstance(node.other, datetime.datetime):
        other = sql_format_datetime(node.other)
    else:
        other = sql_format_date(node.other)
    element, unit = to_sql_string(node.element), node.unit

    def days_between(start: str, end: str) -> str:
        # a date minus a date is the number of days in Postgres and DuckDB and an interval in Spark, but a difference of two timestamps is an
        # interval in all of them, and ANSI's EXTRACT takes the DAY of an interval
        return _extract('DAY', '(' + _cast(end, 'TIMESTAMP') + ' - ' + _cast(start, 'TIMESTAMP') + ')')

    if unit in (DatePart.YEAR, DatePart.MONTH):
        a, b = _cast(element, 'DATE'), _cast(other, 'DATE')
        years = f'({_extract("YEAR", b)} - {_extract("YEAR", a)})'
        if unit == DatePart.YEAR:
            return years
        return f'({years} * 12 + {_extract("MONTH", b)} - {_extract("MONTH", a)})'
    if unit == DatePart.DAY:
        return days_between(_cast(element, 'DATE'), _cast(other, 'DATE'))
    if unit == DatePart.WEEK:  # the Mondays between: the days from the Monday of one week to the Monday of the other, in weeks
        weeks = lambda date: _cast(_date_trunc('week', _cast(date, 'DATE')), 'DATE')  # noqa: E731
        return _cast(f'{days_between(weeks(element), weeks(other))} / 7', 'BIGINT')
    if unit in (DatePart.HOUR, DatePart.MINUTE, DatePart.SECOND):
        part, seconds = unit.value.lower(), {DatePart.HOUR: 3600, DatePart.MINUTE: 60, DatePart.SECOND: 1}[unit]
        between = '(' + _date_trunc(part, _cast(other, 'TIMESTAMP')) + ' - ' + _date_trunc(part, _cast(element, 'TIMESTAMP')) + ')'
        return _cast(f"{_extract('EPOCH', between)} / {seconds}", 'BIGINT')
    raise ValueError(f"A difference between dates is counted in years, months, weeks, days, hours, minutes or seconds, not {unit.value}")


@to_sql_string.register(ConcatOperation)
def _concat(node: ConcatOperation, as_operand: bool = False) -> str:
    return ' || '.join(_operand(part) for part in node.parts)


@to_sql_string.register(IntervalOperation)  # the datetimes are typed, as a select list's constants are
def _interval_between(node: IntervalOperation, as_operand: bool = False) -> str:
    return to_sql_string(node.left) + f' {ArithmeticOperator.SUBTRACT.value} ' + to_sql_string(node.right)


@to_sql_string.register(ArithmeticOperation)
def _arithmetic(node: ArithmeticOperation, as_operand: bool = False) -> str:
    def operand(child: RelationalOperationElement, on_right: bool) -> str:
        sql = _operand(child)
        if isinstance(child, ArithmeticOperation):
            # bracketed where it binds more loosely than this, or is the right operand of a - or / and binds equally (a - (b - c) is not a - b - c)
            here, there = _ARITHMETIC_PRECEDENCE[node.operator], _ARITHMETIC_PRECEDENCE[child.operator]
            if there < here or (there == here and on_right and node.operator in (ArithmeticOperator.SUBTRACT, ArithmeticOperator.DIVIDE)):
                return '(' + sql + ')'
        return sql
    left = operand(node.left, False)
    if node.operator is ArithmeticOperator.DIVIDE and node.integer_operands:
        left = _cast(left, 'DOUBLE PRECISION')  # a division is a double, but PostgreSQL divides an integer by an integer as integers: 1 / 2 is 0
    return left + ' ' + node.operator.value + ' ' + operand(node.right, True)


def _extra_arg_sql(arg) -> str:
    """An extra argument of a function, written as a literal: a string quoted, a vector as the engine's vector literal, a number as it is."""
    if isinstance(arg, str):
        return sql_string_literal(arg)
    if isinstance(arg, VectorValue):  # a vector as pgvector has it: a list of numbers cast to ``VECTOR(n)``
        return _cast('ARRAY[' + ', '.join(repr(number) for number in arg.values) + ']', f'VECTOR({len(arg)})')
    if isinstance(arg, (datetime.date, bool, decimal.Decimal)):  # a date is typed, as it is in a select list: ``DATE '2000-01-01'``, and not the arithmetic ``2000 - 01 - 01``
        return to_sql_string(_value_operand(arg))
    return str(arg)


# --- a query ------------------------------------------------------------------------------------------------------------------------


@to_sql_string.register(Table)
def _table(node: Table, as_operand: bool = False) -> str:
    return node.qualified_name


@to_sql_string.register(TableAlias)
def _table_alias(node: TableAlias, as_operand: bool = False) -> str:
    """``<relation> AS t1``: what follows FROM or JOIN, or an EXISTS reads."""
    return to_sql_string(node.relation) + ' AS ' + node.name


@to_sql_string.register(QuerySpecification)
def _query_specification(node: QuerySpecification, as_operand: bool = False) -> str:
    """A query in brackets: a derived table, or a scalar subquery when it is a value of one column."""
    return '(' + query_to_string(node) + ')'


@to_sql_string.register(UnionOperation)
def _union(node: UnionOperation, as_operand: bool = False) -> str:
    def union(relation: UnionOperation) -> str:
        return side(relation.left) + (' UNION ALL ' if relation.all else ' UNION ') + side(relation.right)

    def side(relation: QueryExpression) -> str:
        if isinstance(relation, UnionOperation):
            return union(relation)
        sql = query_to_string(cast(QuerySpecification, relation))
        # in brackets if it has an ORDER BY, a row limit or an offset, as SQL needs for them to belong to that side and not to the whole union
        if isinstance(relation, OrderedQuerySpecification) and (relation.order_by or relation.limit is not None or relation.offset):
            return '(' + sql + ')'
        return sql
    return '(' + union(node) + ')'


@to_sql_string.register(JoinOperation)
def _join(node: JoinOperation, as_operand: bool = False) -> str:
    """``LEFT OUTER JOIN <relation> AS t1 ON (<condition> [AND <filter>])``, for a join whose target is an alias and whose condition is resolved."""
    assert isinstance(node.target, TableAlias), f"A join is written against the alias of its relation: {node.target!r}"
    condition = node.operation if node.filter is None or isinstance(node.filter, NoOperation) \
        else LogicalOperation(cast(Operation, node.operation), LogicalOperator.AND, node.filter)
    return ' ' + _JOIN_WORDS[node.kind] + ' JOIN ' + to_sql_string(node.target) + ' ON (' + _operand(condition) + ')'


def _select_string(columns: str, table: TableAlias | None, joins: Sequence[JoinOperation], where: str, distinct: bool = False) -> str:
    """``SELECT [DISTINCT] <columns> FROM <table> AS t0 [<joins>] [WHERE <where>]``: the part of a query that an EXISTS has too."""
    sql = 'SELECT ' + ('DISTINCT ' if distinct else '') + columns + ' FROM ' + (to_sql_string(table) if table is not None else '')
    sql += ''.join(to_sql_string(join) for join in joins)
    return sql + (' WHERE ' + where if where else '')


def query_to_string(query: QuerySpecification) -> str:
    """A query as SQL, not in brackets. The query is resolved: its columns, filter, grouping, having and sorts are expressions whose columns are ``TableAliasColumn``s
    (each read under the alias of its table), its ``table`` and the targets of its ``joins`` are aliases, and a relation that is not a table is a query
    or a union that is resolved the same way. ``plan_query`` (``sql_planner``) resolves a query that a finder asked for into such a query."""
    assert query.table is None or isinstance(query.table, TableAlias), f"A resolved query reads from an alias: {query.table!r}"
    sql = _select_string(','.join(to_sql_string(column) for column in query.columns), query.table, query.joins,
                         _operand(query.filter), query.distinct)
    if query.group_by:
        sql += ' GROUP BY ' + ', '.join(to_sql_string(group) for group in query.group_by)
    having = _operand(query.having) if query.having is not None else ''
    if having:
        sql += ' HAVING ' + having
    if isinstance(query, OrderedQuerySpecification):
        if query.order_by:
            sql += ' ' + _order_by(query.order_by)
        if query.limit is not None:
            sql += ' LIMIT ' + str(query.limit)
        if query.offset is not None:
            sql += ' OFFSET ' + str(query.offset)
    return sql
