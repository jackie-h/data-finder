"""
Test specifications for classes mapped to a query written as SQL (sql_queries_mapping.md): the SQL of a Query section is read as
PostgreSQL, and a query over the class is a query over that SQL, written as a derived table. Nothing is created in the database.

    org.people — person_id, first_name, age, firm_id, firm_name; org.firms — id, name; org.trades — acc_num, gsn, qty
"""

import decimal

from datafinder.expressions import count_all
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

SQL_QUERIES_MAPPING = "sql_queries_mapping.md"
_NO_QUERIES = {"graphql": "The GraphQL finder does not read a mapping's SQL queries"}

SQL_QUERIES_FIRM_FINDER_SPECS = FinderSpec(
    finder_name="FirmFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_distinct_query_gives_each_firm_once",
            query=lambda f: f.find_all([f.id_(), f.legal_name()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # the people are four rows and the query gives each firm once: a count is of what the query gives (3), not of the table
            name="a_count_of_a_query_is_a_count_of_its_rows",
            query=lambda f: f.find_all([count_all().alias("n")]),
        ),
        TestExpectation(
            name="a_count_of_a_query_by_each_firm_is_one",
            query=lambda f: f.find_all([f.legal_name(), count_all().alias("n")]).group_by(f.legal_name()).order_by(f.legal_name().ascending()),
        ),
        TestExpectation(
            name="a_join_from_a_query_back_to_the_table_it_reads",
            query=lambda f: f.find_all([f.legal_name(), f.employees().first_name()])
                             .order_by(f.legal_name().ascending(), f.employees().first_name().ascending()),
        ),
    ],
)

SQL_QUERIES_POSITION_FINDER_SPECS = FinderSpec(
    finder_name="PositionFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_group_by_query_gives_the_sum_of_each_group",
            query=lambda f: f.find_all([f.gsn(), f.quantity()]).order_by(f.gsn().ascending()),
        ),
        TestExpectation(
            # the trades are three rows of two goods (G1 twice): the query gives each once, so the count is 2, as COUNT(DISTINCT gsn)
            name="a_count_of_a_group_by_query_is_a_count_of_its_groups",
            query=lambda f: f.find_all([count_all().alias("n")]),
        ),
        TestExpectation(
            name="a_count_of_a_group_by_query_with_a_filter_on_a_computed_column",
            query=lambda f: f.find_all([count_all().alias("n")], f.quantity() > 5),
        ),
        TestExpectation(
            name="a_filter_on_a_column_the_query_computes",
            query=lambda f: f.find_all([f.gsn()], f.quantity() > 5),
        ),
    ],
)

SQL_QUERIES_FIRM_X_PERSON_FINDER_SPECS = FinderSpec(
    finder_name="FirmXPersonFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_query_restricted_by_an_inner_join_and_a_filter",
            # only the people of the firm called Firm X
            query=lambda f: f.find_all([f.id_(), f.first_name()]).order_by(f.id_().ascending()),
        ),
    ],
)

# The people of each firm are counted by a query in the FROM of the query of the class: Firm X has two (Peter and Mary), Beta and Gamma one each
SQL_QUERIES_FIRM_SIZE_FINDER_SPECS = FinderSpec(
    finder_name="FirmSizeFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_query_over_a_query_in_its_from_that_counts_rows_and_has_literals",
            query=lambda f: f.find_all([f.id_(), f.headcount(), f.is_large(), f.weight()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # Firm X has two people who both name it, once: COUNT(col) counts the rows that have a name, COUNT(DISTINCT col) the names
            name="a_count_of_a_column_and_a_count_of_its_distinct_values",
            query=lambda f: f.find_all([f.id_(), f.named(), f.distinct_names()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_filter_on_a_boolean_that_the_query_computes",
            query=lambda f: f.find_all([f.id_()], f.is_large().is_true()),
        ),
        TestExpectation(
            name="a_filter_on_a_decimal_that_the_query_computes",
            query=lambda f: f.find_all([f.id_()], f.weight() > decimal.Decimal("0.5")),
        ),
    ],
)

SQL_QUERIES_TAG_FINDER_SPECS = FinderSpec(
    finder_name="TagFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_property_that_is_an_expression_of_the_querys_columns",
            query=lambda f: f.find_all([f.id_(), f.text()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            # a negative literal, CONCAT, TRIM, and a CASE of an OR with a NOT IN, under a WHERE of an IN list and a NOT of a test for null
            name="properties_that_are_a_negative_literal_a_concat_a_trim_and_a_case_of_or_and_not_in",
            query=lambda f: f.find_all([f.id_(), f.age_less_five(), f.pair(), f.trimmed(), f.band()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_filter_on_the_expression",
            query=lambda f: f.find_all([f.id_()], f.text().eq("Mr Ann")),
        ),
    ],
)

SQL_QUERIES_SHOUT_FINDER_SPECS = FinderSpec(
    finder_name="ShoutFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_query_that_reads_another_query",
            # the query of the firms is a derived table inside the query of their names
            query=lambda f: f.find_all([f.id_(), f.text()]).order_by(f.id_().ascending()),
        ),
    ],
)

SQL_QUERIES_RATE_FINDER_SPECS = FinderSpec(
    finder_name="RateFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_query_with_the_columns_of_a_business_date_range_is_given_the_business_date",
            # CCC has no positive amount, so the query leaves it out; AAA's later rate has an open end (NULL thru_z)
            # the milestoning is written over the columns of the query, outside it
            query=lambda f: f.find_all("2021-06-01", None, [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="an_earlier_business_date_gets_the_earlier_rate_and_a_later_one_the_end_of_the_range",
            query=lambda f: f.find_all("2020-07-01", None, [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="a_date_after_every_range_ended_finds_only_the_open_one",
            query=lambda f: f.find_all("2023-01-01", None, [f.code(), f.amount()]),
        ),
    ],
)

SQL_QUERIES_QUOTE_FINDER_SPECS = FinderSpec(
    finder_name="QuoteFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_query_with_a_processing_and_a_business_range_is_given_both_dates",
            # CCC has no amount, which the query drops
            # each axis ends at its own infinity: a datetime for processing and a date for business
            query=lambda f: f.find_all("2021-06-01", "2021-06-01 00:00:00", [f.code(), f.amount()])
                             .order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="an_earlier_processing_time_gets_the_version_known_then",
            query=lambda f: f.find_all("2021-06-01", "2020-06-01 00:00:00", [f.code(), f.amount()])
                             .order_by(f.code().ascending()),
        ),
    ],
)

SQL_QUERIES_HOLDER_FINDER_SPECS = FinderSpec(
    finder_name="HolderFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_join_to_a_milestoned_query_is_given_the_date_of_the_step",
            # CCC's rate has no positive amount, so the query has no row for it: the left join gives NULL
            query=lambda f: f.find_all([f.id_(), f.rate(business_date="2021-06-01").amount()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_date_of_the_step_picks_the_version",
            query=lambda f: f.find_all([f.id_(), f.rate(business_date="2020-07-01").amount()]).order_by(f.id_().ascending()),
        ),
    ],
)

SQL_QUERIES_UNIT_FINDER_SPECS = FinderSpec(
    finder_name="UnitFinder",
    mapping_file=SQL_QUERIES_MAPPING,
    expectations=[
        TestExpectation(
            name="a_query_is_joined_to_a_second_copy_of_itself_through_its_parent",
            # the parent of Under Hidden is a unit that the query does not give, so it has none
            query=lambda f: f.find_all([f.name(), f.parent().name()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_parent_of_a_parent",
            query=lambda f: f.find_all([f.name(), f.parent().parent().name()], f.name().eq("EMEA Sales")),
        ),
        TestExpectation(
            name="a_filter_on_the_parent",
            query=lambda f: f.find_all([f.name()], f.parent().name().eq("Root")).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="the_children_of_a_unit",
            query=lambda f: f.find_all([f.name(), f.children().name()], f.name().eq("Sales")),
        ),
    ],
)
