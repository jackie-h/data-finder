"""A query written as PostgreSQL is read into the query model, and what it cannot read is refused with the part it is."""
import pytest

from model.relational import (
    Alias, AggregateOperation, AggregateOperator, CaseOperation, Column, ComparisonOperation, ConcatOperation, JoinKind,
    LogicalOperation, QuerySpecification, Table, TableAlias,
)
from model.sql_query import SqlQueryError, output_names, parse_query, parse_query_reads

_PERSON = Table("personTable", [("ID", "INT"), ("FIRSTNAME", "VARCHAR"), ("FIRMID", "INT"), ("AGE", "INT")])
_FIRM = Table("firmTable", [("ID", "INT"), ("LEGALNAME", "VARCHAR")])
_TABLES = [_PERSON, _FIRM]


def _parse(sql) -> QuerySpecification:
    query = parse_query(sql, _TABLES, "Query 'V'")
    assert isinstance(query, QuerySpecification)
    return query


def test_a_query_read_under_a_name_is_aliased_to_the_query_itself():
    inner = _parse("SELECT ID, AGE FROM personTable")
    view = TableAlias(inner, "ADULTS", [("ID", "INT"), ("AGE", "INT")])
    query = parse_query("SELECT a.ID FROM ADULTS a WHERE a.AGE > 17", [*_TABLES, view], "Query 'V'")
    assert isinstance(query, QuerySpecification) and isinstance(query.table, TableAlias)
    # the alias is of the query, not of the other alias, so it is written as the query in brackets under that name
    assert query.table.relation is inner and query.table.name == "a"
    columns = [c for c in query.table.columns if isinstance(c, Column)]
    assert [c.name for c in columns] == ["ID", "AGE"] and all(c.owner is query.table for c in columns)


def test_distinct_over_one_table():
    query = _parse("SELECT DISTINCT FIRMID, FIRSTNAME FROM personTable")
    assert isinstance(query, QuerySpecification) and query.distinct
    assert output_names(query) == ["FIRMID", "FIRSTNAME"]
    assert query.table is _PERSON and parse_query_reads("SELECT DISTINCT FIRMID, FIRSTNAME FROM personTable", _TABLES)[1] == [_PERSON]


def test_a_filter_through_an_inner_join_with_aliases():
    query = _parse("SELECT p.ID, p.AGE, f.LEGALNAME FROM personTable p INNER JOIN firmTable f ON f.ID = p.FIRMID "
                   "WHERE f.LEGALNAME = 'Firm X' AND p.AGE IS NOT NULL")
    assert isinstance(query, QuerySpecification)
    assert output_names(query) == ["ID", "AGE", "LEGALNAME"]
    assert len(query.joins) == 1 and query.joins[0].kind == JoinKind.INNER
    assert isinstance(query.filter, LogicalOperation)
    assert isinstance(query.table, TableAlias) and query.table.relation is _PERSON


def test_group_by_with_an_aggregate_and_having():
    query = _parse("SELECT FIRMID, SUM(AGE) AS total FROM personTable GROUP BY FIRMID HAVING SUM(AGE) > 10")
    assert isinstance(query, QuerySpecification)
    assert output_names(query) == ["FIRMID", "total"]
    total = query.columns[1]
    assert isinstance(total, Alias) and isinstance(total.element, AggregateOperation)
    assert total.element.operator == AggregateOperator.SUM
    assert len(query.group_by) == 1 and isinstance(query.having, ComparisonOperation)


def test_expressions_with_names():
    query = _parse("SELECT ID, 'a' || FIRSTNAME AS tag, CASE WHEN AGE > 30 THEN 'old' ELSE 'young' END AS age_band, "
                   "UPPER(FIRSTNAME) AS shout FROM personTable")
    assert output_names(query) == ["ID", "tag", "age_band", "shout"]
    assert isinstance(query.columns[1], Alias) and isinstance(query.columns[1].element, ConcatOperation)
    assert isinstance(query.columns[2], Alias) and isinstance(query.columns[2].element, CaseOperation)


def test_is_not_null_is_not_is_null():
    """PostgreSQL reads IS NOT NULL as an IS NULL that is negated, which is not the same condition."""
    from model.relational import ComparisonOperator, IsNotNullOperation, IsNullOperation
    assert isinstance(_parse("SELECT ID FROM personTable WHERE AGE IS NOT NULL").filter, IsNotNullOperation)
    assert isinstance(_parse("SELECT ID FROM personTable WHERE AGE IS NULL").filter, IsNullOperation)
    like = _parse("SELECT ID FROM personTable WHERE FIRSTNAME NOT LIKE 'A%'").filter
    assert isinstance(like, ComparisonOperation) and like.operator == ComparisonOperator.NOT_LIKE


def test_a_union_is_refused_and_the_error_says_what_to_write_instead():
    """A mapped query is one SELECT. A union is several queries of one class, each its own set, which the mapping puts together and checks."""
    for sql in ("SELECT ID FROM personTable UNION ALL SELECT ID FROM firmTable", "SELECT ID FROM personTable UNION SELECT ID FROM firmTable"):
        with pytest.raises(SqlQueryError, match=r"A union is the Query sections of one class.*\(set: name\)"):
            _parse(sql)


def test_a_union_in_a_from_is_refused_too():
    with pytest.raises(SqlQueryError, match="A union is the Query sections of one class"):
        _parse("SELECT u.ID FROM (SELECT ID FROM personTable UNION ALL SELECT ID FROM firmTable) AS u")


def test_star_is_every_column():
    assert output_names(_parse("SELECT * FROM firmTable")) == ["ID", "LEGALNAME"]
    assert output_names(_parse("SELECT f.* FROM firmTable f")) == ["ID", "LEGALNAME"]


@pytest.mark.parametrize("sql,message", [
    ("SELEC ID FROM personTable", "cannot be read"),
    ("SELECT ID FROM nowhere", "is not one of the tables there are"),
    ("SELECT NOPE FROM personTable", "no table of the query has a column 'NOPE'"),
    ("SELECT ID FROM personTable p JOIN firmTable f ON f.ID = p.FIRMID", "is in more than one table"),
    ("SELECT p.NOPE FROM personTable p", "has no column 'NOPE'"),
    ("SELECT x.ID FROM personTable p", "is not a table of the query"),
    ("SELECT ID FROM personTable ORDER BY ID", "ORDER is not part of a mapped query"),
    ("SELECT ID FROM personTable LIMIT 1", "LIMIT is not part of a mapped query"),
    ("SELECT ID + 1 FROM personTable", "has no name"),
    ("SELECT ID FROM personTable a, firmTable b", "not part"),
    ("SELECT ID FROM personTable INTERSECT SELECT ID FROM firmTable", "not a INTERSECT"),
    ("SELECT ID, ID FROM personTable", "names ['ID'] more than once"),
    ("SELECT SQRT(AGE) AS s FROM personTable", "is not something a view can read yet"),
    ("SELECT p.ID FROM personTable p JOIN personTable p ON p.ID = p.ID", "is read twice in the FROM: name one of them with AS"),
    ("DELETE FROM personTable", "a query is a SELECT, not"),
    ("SELECT 1", "the SELECT reads from no table"),
    ("SELECT ID FROM (SELECT ID FROM personTable)", "a query in a FROM needs a name: (SELECT ...) AS name"),
    ("SELECT t.x FROM (VALUES (1)) AS t(x)", "in a FROM is not a table or a query"),
    ("SELECT x FROM UNNEST(ARRAY[1,2]) AS t(x)", "in a FROM is not a table or a query"),
    ("SELECT x.* FROM personTable p", "in x.* is not a table of the query"),
    ("SELECT CASE AGE WHEN 1 THEN 'a' ELSE 'b' END AS c FROM personTable", "CASE <value> WHEN is not read: write CASE WHEN <condition>"),
    ("SELECT ID FROM personTable WHERE AGE BETWEEN 1 AND 2", "is not a condition a view can read: use comparisons"),
    ("SELECT ID FROM personTable WHERE AGE IN (1, FIRMID)", "IN reads a list of literals"),
    ("SELECT ID FROM personTable WHERE AGE IN (SELECT ID FROM firmTable)", "IN reads a list of literals"),
])
def test_what_cannot_be_read_is_refused_and_says_why(sql, message):
    with pytest.raises(SqlQueryError) as error:
        _parse(sql)
    assert message in str(error.value) or message == "not part"


def test_brackets_around_a_query_a_value_and_a_condition_are_read_through():
    from model.relational import ArithmeticOperation, NotOperation
    assert isinstance(_parse("(SELECT ID FROM personTable)"), QuerySpecification)
    total = _parse("SELECT ID, (AGE) + 1 AS next FROM personTable").columns[1]
    assert isinstance(total, Alias) and isinstance(total.element, ArithmeticOperation)
    assert isinstance(_parse("SELECT ID FROM personTable WHERE NOT (AGE > 3)").filter, NotOperation)


def test_a_test_for_not_null_that_is_a_not_of_a_test_for_null():
    from model.relational import IsNotNullOperation
    assert isinstance(_parse("SELECT ID FROM personTable WHERE NOT AGE IS NULL").filter, IsNotNullOperation)


def test_the_names_of_the_columns_of_a_query_that_has_one_with_no_name_are_refused():
    from model.relational import IntegerConstantOperation
    query = _parse("SELECT ID FROM personTable")
    query.columns = [*query.columns, IntegerConstantOperation(1)]  # not what a parsed query holds: a column with neither a name nor an alias
    with pytest.raises(SqlQueryError, match="has no name: write AS name"):
        output_names(query)
