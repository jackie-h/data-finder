"""
Test specifications for a milestoning scheme that a schema defines for itself (schema_milestoning_mapping.md).

A table reads the scheme of its schema before the data store's, with the schema's column names and its infinities:

    mkt.quotes — code VARCHAR, amount DOUBLE, recorded_from TIMESTAMP, recorded_to TIMESTAMP (NULL when open), valid_from DATE, valid_to DATE
                 (9999-12-31 when open): the scheme of the ``mkt`` schema, which ends a business range in a date and a processing range in NULL.
    ref.rates  — code VARCHAR, rate DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP (9999-12-31 00:00:00 when open), from_z DATE, thru_z DATE (NULL when open):
                 the ``ref`` schema has no scheme of its own, so it reads the data store's.

The two tables hold the same four rows, and the specs ask the same three questions of each, so a difference between them is the scheme. A business range
that ends in an infinity date accepts no NULL end, and one that ends in NULL accepts it.
"""

from datafinder_examples_tests.spec import FinderSpec, TestExpectation

SCHEMA_MILESTONING_MAPPING = "schema_milestoning_mapping.md"

SCHEMA_MILESTONING_QUOTE_FINDER_SPECS = FinderSpec(
    finder_name="QuoteFinder",
    mapping_file=SCHEMA_MILESTONING_MAPPING,
    expectations=[
        TestExpectation(
            # the columns of the schema's scheme, recorded_from and valid_from; a processing end of NULL is accepted, a business end of 9999-12-31 is a date
            name="a_table_of_a_schema_reads_the_columns_and_infinities_of_its_scheme",
            query=lambda f: f.find_all("2021-06-01", "2021-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            # Q2's business range ended in 2022
            name="a_row_whose_business_range_has_ended_is_left_out",
            query=lambda f: f.find_all("2023-01-01", "2021-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="a_processing_time_before_a_row_was_replaced_gets_the_earlier_version",
            query=lambda f: f.find_all("2021-06-01", "2020-06-01 00:00:00", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
    ],
)

SCHEMA_MILESTONING_RATE_FINDER_SPECS = FinderSpec(
    finder_name="RateFinder",
    mapping_file=SCHEMA_MILESTONING_MAPPING,
    expectations=[
        TestExpectation(
            # no scheme in the schema: the data store's, with in_z and from_z, a processing end of 9999-12-31 00:00:00 and a business end of NULL
            name="a_table_of_a_schema_with_no_scheme_reads_the_data_stores",
            query=lambda f: f.find_all("2021-06-01", "2021-06-01 00:00:00", [f.code(), f.rate()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="a_row_whose_business_range_has_ended_is_left_out",
            query=lambda f: f.find_all("2023-01-01", "2021-06-01 00:00:00", [f.code(), f.rate()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="a_processing_time_before_a_row_was_replaced_gets_the_earlier_version",
            query=lambda f: f.find_all("2021-06-01", "2020-06-01 00:00:00", [f.code(), f.rate()]).order_by(f.code().ascending()),
        ),
    ],
)
