"""
Test specifications for a table that overrides parts of its milestoning scheme (table_milestoning_mapping.md).

A table names the scheme it is milestoned by, and may map a column to the id of a part of it (validFrom, businessFrom, businessDate, ...) or give an
infinity of its own: what it does not say is the scheme's, here the data store's ``bitemporal`` (in_z and out_z, a processing range that ends in
9999-12-31 00:00:00 when open, and a business range from_z to thru_z that ends in NULL when open).

    mkt.quotes — code, amount, in_z, out_z, from_z, thru_z: names the scheme and no more, so the scheme as it is.
    mkt.rates  — code, rate, in_z, out_z, valid_from, valid_to: maps its own business range columns, which end in the date 9999-12-31 and not NULL.
    mkt.fees   — code, amount, in_z, out_z, fee_date: a business date in place of a business range.

Each is asked at the business date and processing time of the first spec of its class, and again at the second.
"""

from datafinder_examples_tests.spec import FinderSpec, TestExpectation

TABLE_MILESTONING_MAPPING = "table_milestoning_mapping.md"

TABLE_MILESTONING_QUOTE_FINDER_SPECS = FinderSpec(
    finder_name="QuoteFinder",
    mapping_file=TABLE_MILESTONING_MAPPING,
    expectations=[
        TestExpectation(
            # Q1 and Q5 are open at 2024-06-01 (a business end of NULL or a date far on); Q2 ended on 2024-05-01, Q3 starts on 2024-07-01, Q4 was replaced on 2024-03-01
            name="a_table_that_names_its_scheme_and_no_more_has_the_scheme_as_it_is",
            query=lambda f: f.find_all("2024-06-01", "2024-06-02", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            # at 2024-04-01, as known on 2024-02-01: Q2 has not ended and Q4 has not been replaced
            name="a_row_that_is_not_yet_ended_or_replaced_is_there_at_an_earlier_date",
            query=lambda f: f.find_all("2024-04-01", "2024-02-01", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
    ],
)

TABLE_MILESTONING_RATE_FINDER_SPECS = FinderSpec(
    finder_name="RateFinder",
    mapping_file=TABLE_MILESTONING_MAPPING,
    expectations=[
        TestExpectation(
            # the business range ends in the date 9999-12-31 for a rate that is open (R1); R3 ends in NULL, which this table does not accept as open
            name="a_business_infinity_of_the_table_ends_the_range_in_that_date",
            query=lambda f: f.find_all("2024-06-01", "2024-06-02", [f.code(), f.rate()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="a_rate_is_there_before_its_range_ends",
            query=lambda f: f.find_all("2024-04-01", "2024-06-02", [f.code(), f.rate()]).order_by(f.code().ascending()),
        ),
    ],
)

TABLE_MILESTONING_FEE_FINDER_SPECS = FinderSpec(
    finder_name="FeeFinder",
    mapping_file=TABLE_MILESTONING_MAPPING,
    expectations=[
        TestExpectation(
            # F1 is on 2024-06-01, F2 on the next day, and F3 on 2024-06-01 but was replaced on 2024-03-01
            name="a_business_date_takes_the_place_of_a_business_range",
            query=lambda f: f.find_all("2024-06-01", "2024-06-02", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
        TestExpectation(
            name="a_business_date_is_the_day_and_not_a_range",
            query=lambda f: f.find_all("2024-06-02", "2024-06-02", [f.code(), f.amount()]).order_by(f.code().ascending()),
        ),
    ],
)
