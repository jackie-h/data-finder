"""
Test specifications for a milestoned step read through a union, using milestoned_union_mapping.md.

Order, Product and ProductClassification are each the union of two sets that read the same table, so every row is there twice, and every
set of a class joins every set of the class it reaches. Product and ProductClassification are milestoned by a business snapshot date; Order
is not. A query reads Order, then its product at a date, then the classification of that product at the same date.

    OrderTable                                          — id INT, prodFk INT: order 1 has product 1, order 2 has product 2
    ProductTableWithBusinessSnapshotMilestoning         — id INT, name VARCHAR, type VARCHAR, snapshotDate DATE:
                                                          product 1 on 2015-08-15, product 2 on 2015-08-26 (ProductName1) and 2015-10-16,
                                                          product 3 (OPTION) on 2015-08-26
    ProductClassificationTableWithBusinessSnapshotMilestoning — type VARCHAR, type_description VARCHAR, snapshotDate DATE:
                                                          STOCK has a description on 2015-08-15 (V1), 08-26 (V2), 09-15 (V3) and 10-17 (V4)

On 2015-08-26 only order 2 has a product (product 2, STOCK), and the one classification it has is STOCK DESC-V2. Each of its rows is
found for each of the 2 sets of Order and, through it, for each of the 2 sets of Product, so 4 rows; the classification is found in each
of its 2 sets.

The first milestoned step, the product, is read once for the filter and the columns. A milestoned step reached through it, the
classification, is joined once for the filter and once for the columns, as Legend joins it: the filter is for one row of the table and the
column is read from another, so a row is found for each pair, 2 x 2 for the sets of the classification.
"""

from datafinder_examples_tests.spec import FinderSpec, TestExpectation

_DATE = "2015-08-26"
_STOCK_DESCRIPTION = "STOCK DESC-V2"

def _over_the_product(f, columns_and_condition):
    """A query over the product as of the date, a step that the filter and the columns both use, as Legend's ``$o.product(%date)`` is
    written twice for one step."""
    columns, condition = columns_and_condition(f, f.product(business_date=_DATE))
    return f.find_all(columns, condition) if condition is not None else f.find_all(columns)


MILESTONED_UNION_ORDER_FINDER_SPECS = FinderSpec(
    finder_name="OrderFinder",
    mapping_file="milestoned_union_mapping.md",
    expectations=[
        TestExpectation(
            name="a_union_finds_each_row_for_each_of_its_sets",
            query=lambda f: f.find_all([f.id_()]).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_milestoned_step_is_found_for_each_pair_of_sets_and_is_missing_where_the_date_has_no_row",
            # order 1's product is dated 2015-08-15, so on the 26th it has none: its 2 rows keep a missing name; order 2's is found
            # for each of its 2 sets and, through each, each of the 2 sets of Product
            query=lambda f: _over_the_product(f, lambda f, p: ([f.id_(), p.name()], None)).order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="the_first_milestoned_step_is_one_join_for_the_filter_and_the_columns",
            query=lambda f: _over_the_product(f, lambda f, p: ([p.id_()], p.name().eq("ProductName1"))),
        ),
        TestExpectation(
            name="the_same_milestoned_step_written_twice_is_one_join_when_the_column_is_the_condition",
            # the column is the comparison the filter makes, so each row that is kept says true: the 4 rows of the spec above
            query=lambda f: f.find_all([f.product(business_date=_DATE).name().eq("ProductName1").alias("Product Name")],
                                       f.product(business_date=_DATE).name().eq("ProductName1")),
        ),
        TestExpectation(
            name="a_milestoned_step_that_is_only_filtered_is_one_join",
            query=lambda f: _over_the_product(
                f, lambda f, p: ([f.id_()], p.classification().description().eq(_STOCK_DESCRIPTION))),
        ),
        TestExpectation(
            name="a_milestoned_step_that_is_only_read_is_one_join",
            # order 1 has no product that day, so its 2 rows have no classification; order 2 has the 8 pairs of sets
            query=lambda f: _over_the_product(f, lambda f, p: ([f.id_(), p.classification().type_()], None))
            .order_by(f.id_().ascending()),
        ),
        TestExpectation(
            name="a_milestoned_step_reached_through_another_is_two_joins_when_it_is_filtered_and_read",
            # the 8 pairs of sets, each found for each of the 2 sets of the classification that the column is read from
            query=lambda f: _over_the_product(
                f, lambda f, p: ([p.classification().type_()], p.classification().description().eq(_STOCK_DESCRIPTION))),
        ),
        TestExpectation(
            name="the_same_path_of_two_steps_written_twice_is_the_same_joins",
            # the product and the classification of it, each written again for the column: the product is one step, so the
            # joins are those of the spec above, where the product is held in a variable
            query=lambda f: f.find_all(
                [f.product(business_date=_DATE).classification().type_()],
                f.product(business_date=_DATE).classification().description().eq(_STOCK_DESCRIPTION)),
        ),
        TestExpectation(
            name="every_column_that_is_read_shares_the_join_of_the_step_that_is_not_the_filter",
            query=lambda f: _over_the_product(
                f, lambda f, p: ([p.classification().type_(), p.classification().description()],
                                 p.classification().description().eq(_STOCK_DESCRIPTION))),
        ),
        TestExpectation(
            name="the_same_milestoned_step_written_twice_is_one_join",
            # the filter's product and the column's product are one step, as when it is held in a variable: written again with the
            # same date it is the same step, with one join from each of the 2 sets of Order, so the 4 rows of the first spec
            query=lambda f: f.find_all([f.product(business_date=_DATE).id_()],
                                       f.product(business_date=_DATE).name().eq("ProductName1")),
        ),
    ],
)
