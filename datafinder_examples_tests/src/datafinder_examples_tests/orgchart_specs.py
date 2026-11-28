"""
Test specifications for the simple org chart domain (orgchart_mapping.md).

    hr.employees — id INT, name VARCHAR, manager_id INT
"""
import numpy as np

from datafinder import constant, when
from datafinder.expressions import count_all
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

ORGCHART_MAPPING = "orgchart_mapping.md"

ORGCHART_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    expectations=[
        TestExpectation(
            name="all_employees",
            query=lambda f: f.find_all([f.id_(), f.name()]).order_by(f.id_().ascending()),
            expected_columns=["Id", "Name"],
            expected_result=np.array([[1, "Alice"], [2, "Bob"], [3, "Carol"], [4, "Dave"]], dtype=object),
        ),
        TestExpectation(
            name="manager_name_for_bob",
            query=lambda f: f.find_all([f.name(), f.manager().name()], f.name().eq("Bob")),
            expected_columns=["Name", "Manager Name"],
            expected_result=np.array([["Bob", "Alice"]], dtype=object),
        ),
        TestExpectation(
            name="a_step_keeps_the_name_a_column_was_given",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")]).distinct()
                 .extend(size=lambda r: r.employeeName.length())
                 .filter(lambda r: r.size > 4)
                 .select("employeeName", "size")),
            expected_columns=["employeeName", "size"],
            expected_result=np.array([["Alice", 5], ["Carol", 5]], dtype=object),
        ),
        TestExpectation(
            name="a_step_is_ordered_by_a_column_of_the_result_before_it",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].descending()))(
                f.find_all([f.name().alias("employeeName")]).limit(3).filter(lambda r: r.employeeName != "Bob")),
            expected_columns=["employeeName"],
            expected_result=np.array([["Carol"], ["Alice"]], dtype=object),
        ),
        TestExpectation(
            name="the_manager_of_a_manager",
            skip_backends={"graphql": "The GraphQL finder does not follow a navigation of a class to itself twice"},
            query=lambda f: f.find_all([f.name(), f.manager().manager().name()], f.name().eq("Dave")),
            expected_columns=["Name", "Manager Manager Name"],
            expected_result=np.array([["Dave", "Alice"]], dtype=object),
        ),
        TestExpectation(
            name="a_result_is_ordered_by_a_column_that_is_a_constant",
            skip_backends={"graphql": "The GraphQL engine does not order the columns of a result"},
            query=lambda f: (lambda r: r.order_by(r["greeting"].ascending(), r["name"].descending()))(
                f.find_all([f.name().alias("name"), constant("Hello").alias("greeting")])),
            expected_columns=["name", "greeting"],
            expected_result=np.array([["Dave", "Hello"], ["Carol", "Hello"], ["Bob", "Hello"], ["Alice", "Hello"]], dtype=object),
        ),
        TestExpectation(
            name="a_result_is_ordered_by_a_column_of_the_result_it_was_made_from",
            skip_backends={"graphql": "The GraphQL engine does not order the columns of a result"},
            query=lambda f: (lambda r: r.distinct().order_by(r["employeeName"].descending()))(
                f.find_all([f.name().alias("employeeName")])),
            expected_columns=["employeeName"],
            expected_result=np.array([["Dave"], ["Carol"], ["Bob"], ["Alice"]], dtype=object),
        ),
        # --- a step over a result is part of the select the result is, as far as it can be ---
        TestExpectation(
            name="a_filter_of_a_result_is_in_its_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")]).filter(lambda r: r.employeeName != "Bob")),
            expected_columns=["employeeName"],
            expected_result=np.array([["Alice"], ["Carol"], ["Dave"]], dtype=object),
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="an_extend_and_a_filter_on_the_column_it_made_are_in_one_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")])
                 .extend(size=lambda r: r.employeeName.length())
                 .filter(lambda r: r.size > 4, lambda r: r.employeeName != "Alice")),
            expected_columns=["employeeName", "size"],
            expected_result=np.array([["Carol", 5]], dtype=object),
            expected_sql={"duckdb": "LENGTH(t0.name) > 4"},
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="a_filter_of_a_filter_is_one_where",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName")]).filter(lambda r: r.employeeName != "Bob").filter(lambda r: r.employeeName != "Dave")),
            expected_columns=["employeeName"],
            expected_result=np.array([["Alice"], ["Carol"]], dtype=object),
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="a_select_of_the_columns_of_a_result_is_in_its_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["size"].ascending(), r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName"), f.id_().alias("id")])
                 .extend(size=lambda r: r.employeeName.length())
                 .select("size", "employeeName")),
            expected_columns=["size", "employeeName"],
            expected_result=np.array([[3, "Bob"], [4, "Dave"], [5, "Alice"], [5, "Carol"]], dtype=object),
            expected_sql={"duckdb": "LENGTH(t0.name) AS \"size\""},
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="a_column_renamed_by_extend_and_select_is_in_one_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["First Name"].ascending()))(
                f.find_all([f.name().alias("firstName")])
                 .extend(**{"First Name": lambda r: r.firstName})
                 .select("First Name")),
            expected_columns=["First Name"],
            expected_result=np.array([["Alice"], ["Bob"], ["Carol"], ["Dave"]], dtype=object),
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="an_aggregate_of_a_filtered_result_is_in_one_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["small"].ascending()))(
                f.find_all([f.name().alias("employeeName"), f.id_().alias("id")])
                 .filter(lambda r: r.employeeName != "Dave")
                 .extend(small=lambda r: r.id < 3)
                 .group_by(lambda r: r.small)
                 .aggregate(total=lambda r: r.id.sum())),
            expected_columns=["small", "total"],
            expected_result=np.array([[False, 3], [True, 3]], dtype=object),
            expected_sql={"duckdb": "GROUP BY t0.id < 3"},
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="an_aggregate_of_the_whole_result_is_in_one_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: f.find_all([f.id_().alias("id")]).filter(lambda r: r.id > 1).aggregate(total=lambda r: r.id.sum(), n=lambda r: r.id.count()),
            expected_columns=["total", "n"],
            expected_result=np.array([[9, 3]], dtype=object),
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="a_filter_on_an_aggregate_is_over_the_select_that_made_it",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: f.find_all([f.id_().alias("id")]).aggregate(total=lambda r: r.id.sum()).filter(lambda r: r.total > 5),
            expected_columns=["total"],
            expected_result=np.array([[10]], dtype=object),
            expected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="distinct_after_an_order_is_in_the_select_that_orders",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].descending()).distinct())(
                f.find_all([f.name().alias("employeeName")])),
            expected_columns=["employeeName"],
            expected_result=np.array([["Dave"], ["Carol"], ["Bob"], ["Alice"]], dtype=object),
            expected_sql={"duckdb": "SELECT DISTINCT"},
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="a_column_that_is_a_condition_can_be_tested_in_a_list_in_the_select",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["id"].ascending()))(
                f.find_all([f.id_().alias("id"), (f.id_() > 2).alias("big")]).extend(listed=lambda r: r.big.is_in([True]))),
            expected_columns=["id", "big", "listed"],
            expected_result=np.array([[1, False, False], [2, False, False], [3, True, True], [4, True, True]], dtype=object),
            unexpected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="a_filter_on_a_window_column_is_still_over_the_select_that_made_it",
            skip_backends={"graphql": "The GraphQL engine does not run steps over a result"},
            query=lambda f: (lambda r: r.order_by(r["employeeName"].ascending()))(
                f.find_all([f.name().alias("employeeName"), f.id_().alias("id")])
                 .extend(newest=lambda r: r.id.max().over())
                 .filter(lambda r: r.id == r.newest)),
            expected_columns=["employeeName", "id", "newest"],
            expected_result=np.array([["Dave", 4, 4]], dtype=object),
            expected_sql={"duckdb": "(SELECT"},
        ),
        TestExpectation(
            name="fill_null_replaces_a_missing_manager",
            query=lambda f: f.find_all(
                [f.name(), f.manager().name().fill_null("nobody")]
            ).order_by(f.id_().ascending()),
            expected_columns=["Name", "Fill Null Manager Name"],
            expected_result=np.array(
                [["Alice", "nobody"], ["Bob", "Alice"], ["Carol", "Alice"], ["Dave", "Bob"]], dtype=object),
            expected_sql={"duckdb": "COALESCE(t1.name, 'nobody')"},
        ),
        TestExpectation(
            name="concat_with_a_missing_part_is_missing",
            skip_backends={"graphql": "The GraphQL finder cannot join text"},
            query=lambda f: f.find_all(
                [f.name() + " reports to " + f.manager().name()]
            ).order_by(f.id_().ascending()),
            expected_columns=["Expression"],
            expected_result=np.array(
                [[None], ["Bob reports to Alice"], ["Carol reports to Alice"], ["Dave reports to Bob"]], dtype=object),
        ),
        TestExpectation(
            name="filter_on_a_function_of_a_related_column",
            skip_backends={"graphql": "A filter on an expression cannot be pushed to the server"},
            query=lambda f: f.find_all(
                [f.name()], f.manager().name().upper().eq("ALICE")
            ).order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Bob"], ["Carol"]], dtype=object),
        ),
        TestExpectation(
            name="a_condition_on_a_related_column_as_a_column",
            skip_backends={"graphql": "The GraphQL finder cannot compute a condition as a column"},
            query=lambda f: f.find_all(
                [f.name(), f.manager().name().is_none()]
            ).order_by(f.id_().ascending()),
            expected_columns=["Name", "Expression"],
            expected_result=np.array(
                [["Alice", True], ["Bob", False], ["Carol", False], ["Dave", False]], dtype=object),
        ),
        TestExpectation(
            name="a_comparison_with_a_missing_value_is_missing",
            skip_backends={"graphql": "The GraphQL finder cannot compute a condition as a column"},
            query=lambda f: f.find_all(
                [f.name(), f.manager().name().eq("Alice")]
            ).order_by(f.id_().ascending()),
            expected_columns=["Name", "Expression"],
            expected_result=np.array(
                [["Alice", None], ["Bob", True], ["Carol", True], ["Dave", False]], dtype=object),
        ),
        TestExpectation(
            name="alias_names_a_column_reached_through_an_association",
            query=lambda f: f.find_all(
                [f.name().alias("Employee"), f.manager().name().alias("Boss")], f.name().eq("Bob")
            ),
            expected_columns=["Employee", "Boss"],
            expected_result=np.array([["Bob", "Alice"]], dtype=object),
        ),
        TestExpectation(
            name="fill_null_leaves_a_value_that_is_there",
            query=lambda f: f.find_all(
                [f.name().fill_null("nobody")], f.name().eq("Bob")
            ),
            expected_columns=["Fill Null Name"],
            expected_result=np.array([["Bob"]], dtype=object),
        ),
        TestExpectation(
            name="if_on_a_related_column_with_a_fallback",
            skip_backends={"graphql": "The GraphQL finder cannot compute a conditional"},
            query=lambda f: f.find_all(
                [f.name(), when(f.manager().name().is_none()).then("top").otherwise(f.manager().name())]
            ).order_by(f.id_().ascending()),
            expected_columns=["Name", "Expression"],
            expected_result=np.array(
                [["Alice", "top"], ["Bob", "Alice"], ["Carol", "Alice"], ["Dave", "Bob"]], dtype=object),
        ),
        TestExpectation(
            name="if_whose_condition_is_missing_takes_otherwise",
            skip_backends={"graphql": "The GraphQL finder cannot compute a conditional"},
            query=lambda f: f.find_all(
                [f.name(), when(f.manager().name().eq("Alice")).then("alice").otherwise("other")]
            ).order_by(f.id_().ascending()),
            expected_columns=["Name", "Expression"],
            expected_result=np.array(
                [["Alice", "other"], ["Bob", "alice"], ["Carol", "alice"], ["Dave", "other"]],
                dtype=object),
        ),
        TestExpectation(
            name="if_as_a_filter_on_a_related_column_keeps_the_rows_with_no_related_row_out",
            skip_backends={"graphql": "The GraphQL finder cannot compute a conditional"},
            query=lambda f: f.find_all(
                [f.name()], when(f.manager().name().eq("Alice")).then(True).otherwise(False)
            ).order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Bob"], ["Carol"]], dtype=object),
        ),
        TestExpectation(
            name="if_as_a_filter_on_a_related_column_with_a_missing_row_taking_otherwise",
            skip_backends={"graphql": "The GraphQL finder cannot compute a conditional"},
            query=lambda f: f.find_all(
                [f.name()], when(f.manager().name().eq("Alice")).then(False).otherwise(True)
            ).order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Alice"], ["Dave"]], dtype=object),
        ),
        TestExpectation(
            name="manager_name_for_dave",
            query=lambda f: f.find_all([f.name(), f.manager().name()], f.name().eq("Dave")),
            expected_columns=["Name", "Manager Name"],
            expected_result=np.array([["Dave", "Bob"]], dtype=object),
        ),
        TestExpectation(
            name="filter_by_manager_alice",
            query=lambda f: f.find_all(
                [f.name()], f.manager().name().eq("Alice")
            ).order_by(f.name().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Bob"], ["Carol"]], dtype=object),
        ),
        TestExpectation(
            name="filter_by_manager_bob",
            query=lambda f: f.find_all([f.name()], f.manager().name().eq("Bob")),
            expected_columns=["Name"],
            expected_result=np.array([["Dave"]], dtype=object),
        ),
    ],
)


# An aggregate over a to-many association is computed for each row of the root table, so each employee gets the
# aggregate of their own reports; employees with no reports get a count of 0.
ORGCHART_AGGREGATE_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    skip_backends={"graphql": "The GraphQL finder has no count() yet"},
    expectations=[
        TestExpectation(
            name="count_of_reports_for_each_employee",
            query=lambda f: f.find_all(
                [f.name(), f.employees().id_().count()]
            ).order_by(f.name().ascending()),
            expected_columns=["Name", "Employees Id Count"],
            expected_result=np.array([["Alice", 2], ["Bob", 1], ["Carol", 0], ["Dave", 0]], dtype=object),
            expected_sql={"duckdb": "GROUP BY t0.id, t0.name"},
        ),
        TestExpectation(
            name="count_of_reports_alone_is_still_for_each_employee",
            query=lambda f: f.find_all(
                [f.employees().id_().count()]
            ).order_by(f.id_().ascending()),
            expected_columns=["Employees Id Count"],
            expected_result=np.array([[2], [1], [0], [0]], dtype=object),
            expected_sql={"duckdb": "GROUP BY t0.id ORDER BY t0.id ASC"},
        ),
        TestExpectation(
            name="explicit_group_by_is_used_as_given",
            query=lambda f: f.find_all(
                [f.manager().name(), f.id_().count()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            expected_columns=["Manager Name", "Id Count"],
            # the employee with no manager is first: a missing value is the smallest, so it comes first when ascending
            expected_result=np.array([[None, 1], ["Alice", 2], ["Bob", 1]], dtype=object),
        ),
        TestExpectation(
            name="aggregate_over_a_to_one_association_groups_by_the_plain_columns",
            query=lambda f: f.find_all(
                [f.manager().name(), f.id_().count()]
            ).order_by(f.manager().name().ascending()),
            expected_columns=["Manager Name", "Id Count"],
            # the employee with no manager is first: a missing value is the smallest, so it comes first when ascending
            expected_result=np.array([[None, 1], ["Alice", 2], ["Bob", 1]], dtype=object),
            expected_sql={"duckdb": "GROUP BY t1.name"},
        ),
        # An aggregate of an aggregate: the inner one is worked out for each employee, over their own reports, and the outer one over the groups
        # of the query. Alice's reports are Bob (2) and Carol (3), and Bob's is Dave (4): the employee ids each has are summed, 5 and 4, and
        # Carol and Dave have no reports, so their sum is missing and no group counts it.
        TestExpectation(
            name="sum_of_the_sums_of_the_reports_ids_by_manager",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().sum().sum()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            expected_columns=["Manager Name", "Sum Expression"],
            # Alice has no manager: her 5 is the first group's. Alice's group is Bob's 4 and Carol's missing sum, and Bob's is Dave's missing sum.
            expected_result=np.array([[None, 5], ["Alice", 4], ["Bob", None]], dtype=object),
            # the inner sums are read from a query of their own, grouped by the employee, which each employee is joined to
            expected_sql={"duckdb": "GROUP BY t3.id) AS t2 ON (t0.id = t2.id)"},
        ),
        TestExpectation(
            name="average_of_the_counts_of_the_reports_by_manager",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().count().average()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            expected_columns=["Manager Name", "Average Expression"],
            # the counts are Alice 2, Bob 1, Carol 0 and Dave 0: Alice's group is 2, Alice's reports' (Bob and Carol) is (1 + 0) / 2, Bob's reports' is 0
            expected_result=np.array([[None, 2.0], ["Alice", 0.5], ["Bob", 0.0]], dtype=object),
        ),
        TestExpectation(
            name="aggregate_of_an_aggregate_alone_covers_every_employee",
            query=lambda f: f.find_all([f.employees().id_().sum().sum()]),
            expected_columns=["Sum Expression"],
            expected_result=np.array([[9]], dtype=object),  # 5 + 4
        ),
        TestExpectation(
            name="join_of_the_joined_names_of_the_reports",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().name().join("*").join("-")]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            expected_columns=["Manager Name", "Join Expression"],
            # Alice's reports are joined to "Bob*Carol" and Bob's to "Dave", which are in the groups of their manager; a missing text is skipped
            expected_result=np.array([[None, "Bob*Carol"], ["Alice", "Dave"], ["Bob", None]], dtype=object),
        ),
        # The same reports are read two ways in one query: each report is a row (the count), and each employee's reports are summed first
        # (the maximum of those).
        TestExpectation(
            name="an_aggregate_of_the_reports_beside_an_aggregate_of_an_aggregate_of_them",
            query=lambda f: f.find_all(
                [f.manager().name(), f.employees().id_().count(), f.employees().id_().sum().max()]
            ).group_by(f.manager().name()).order_by(f.manager().name().ascending()),
            expected_columns=["Manager Name", "Employees Id Count", "Max Expression"],
            expected_result=np.array([[None, 2, 5], ["Alice", 1, 4], ["Bob", 0, None]], dtype=object),
        ),
    ],
)


# exists() and not_exists() on a to-many association ask whether a row exists, so a manager with several reports is
# one row, and counts once. Alice has two reports (Bob and Carol), Bob has one (Dave); Carol and Dave have none. The
# reports are rows of the same table, so the sub-select has an alias of its own.
ORGCHART_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="EmployeeFinder",
    mapping_file=ORGCHART_MAPPING,
    skip_backends={"graphql": "The GraphQL finder has no exists on a to-many association"},
    expectations=[
        TestExpectation(
            name="exists_to_many_is_one_row_however_many_rows_match",
            query=lambda f: f.find_all([f.name()], f.employees().exists()).order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Alice"], ["Bob"]], dtype=object),
            expected_sql={"duckdb": 'SELECT DISTINCT t2.manager_id AS "manager_id" FROM hr.employees AS t2'},
        ),
        TestExpectation(
            name="exists_to_many_counts_a_row_once",
            query=lambda f: f.find_all([count_all()], f.employees().exists()),
            expected_columns=["Count"],
            expected_result=np.array([[2]], dtype=object),
        ),
        TestExpectation(
            name="not_exists_to_many_is_a_row_with_no_match",
            query=lambda f: f.find_all([f.name()], f.employees().not_exists()).order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Carol"], ["Dave"]], dtype=object),
        ),
        TestExpectation(
            name="exists_and_not_exists_on_one_step_cover_every_row_once",
            query=lambda f: f.find_all(
                [f.name()], f.employees().exists().or_(f.employees().not_exists())
            ).order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Alice"], ["Bob"], ["Carol"], ["Dave"]], dtype=object),
        ),
        TestExpectation(
            # Bob, Carol and Dave each have a manager with reports. Alice has two, so a join would repeat Bob and Carol.
            name="exists_to_many_through_a_to_one_step_is_one_row",
            query=lambda f: f.find_all([f.name()], f.manager().employees().exists())
            .order_by(f.id_().ascending()),
            expected_columns=["Name"],
            expected_result=np.array([["Bob"], ["Carol"], ["Dave"]], dtype=object),
            expected_sql={"duckdb": "SELECT DISTINCT"},
        ),
        TestExpectation(
            # A value read through the step is a row for each report, and exists() then holds for a report in the result
            name="reading_a_value_through_the_step_keeps_a_row_for_each_match",
            query=lambda f: f.find_all([f.name(), f.employees().name()], f.employees().exists())
            .order_by(f.id_().ascending(), f.employees().name().ascending()),
            expected_columns=["Name", "Employees Name"],
            expected_result=np.array([["Alice", "Bob"], ["Alice", "Carol"], ["Bob", "Dave"]], dtype=object),
            unexpected_sql={"duckdb": "SELECT DISTINCT"},
        ),
    ],
)
