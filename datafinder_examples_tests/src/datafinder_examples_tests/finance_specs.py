"""
Test specifications for the finance domain (finance_mapping.md).

Backends must seed their database with ACCOUNTS, PRICES, TRADES, and POSITIONS
before running these specs.  Column ordering matches the tables in finance_mapping.md:

    ref_data.account_master  — ID INT, ACCT_NAME VARCHAR, BRANCH_ID INT, in_z TIMESTAMP, out_z TIMESTAMP
    ref_data.branch          — ID INT, CITY VARCHAR
    ref_data.desk            — ID INT, NAME VARCHAR
    ref_data.price           — SYM VARCHAR, PRICE DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP
    trading.trades           — sym VARCHAR, price DOUBLE, is_settled BOOLEAN,
                               account_id INT, in_z TIMESTAMP, out_z TIMESTAMP
    trading.contractualposition — DATE DATE, QUANTITY DOUBLE, NPV DOUBLE, ACCOUNT_ID INT,
                                  in_z TIMESTAMP, out_z TIMESTAMP
    trading.financialmeasure — DATE DATE, ACCOUNT_ID INT, MEASURE_TYPE VARCHAR, MEASURE_VALUE DECIMAL(18,2),
                               in_z TIMESTAMP, out_z TIMESTAMP

Trade data:
    AAPL: price=84.11, is_settled=True,  in_z=2020-01-01 00:00:00, out_z=9999-12-31 23:59:59
    GOOG: price=200.0, is_settled=False, in_z=2020-01-01 00:00:00, out_z=2022-01-01 00:00:00

    MSFT: price=300.0, is_settled=True,  in_z=2024-01-01 00:00:00, out_z=9999-12-31 23:59:59, account 2

Account 1 has two versions, which point at different branches:
    'Acme Ltd'  branch 10 (London)    in_z=2020-01-01 00:00:00, out_z=2022-01-01 00:00:00
    'Acme Corp' branch 11 (New York)  in_z=2022-01-01 00:00:00, out_z=9999-12-31 23:59:59
Accounts are part of desks (1 Equities, 2 Rates, 3 Credit): 'Acme Ltd' is on Rates, 'Acme Corp' and 'Beta Inc' are on
Equities, and no account is on Credit. Every position is on account 1, 'Acme': 100 on 2023-01-15, 200 on 2023-01-16 and 100 on 2023-01-17 (so two of them have
quantity 100), and a 90 on 2023-01-15 that was replaced by the 100.
Account 2 only becomes live after MSFT does, so for a while MSFT has an account row but no live account:
    'Beta Inc'  branch 11 (New York)  in_z=2024-06-01 00:00:00, out_z=9999-12-31 23:59:59
"""
import datetime


import decimal

from datafinder.expressions import count_all
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

FINANCE_MAPPING = "finance_mapping.md"

_AT = "2023-12-01 12:00:00"
# Processing time at which both AAPL and GOOG are active (before GOOG expires 2022-01-01)
_BOTH_AT = "2021-06-01 12:00:00"
# valid_from for both trades = 2020-01-01 00:00:00
_VALID_FROM = datetime.datetime(2020, 1, 1, 0, 0, 0)
# MSFT is live from 2024-01-01 but its account (2) only from 2024-06-01
_MSFT_WITHOUT_LIVE_ACCOUNT_AT = "2024-03-01 12:00:00"
_MSFT_WITH_LIVE_ACCOUNT_AT = "2024-09-01 12:00:00"

ACCOUNT_FINDER_SPECS = FinderSpec(
    finder_name="AccountFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="account_by_id",
            query=lambda f: f.find_all(None, _AT, [f.id_(), f.name()], f.id_().eq(1)),
        ),
        # A navigation filtered by the value of a Boolean: the account has an unsettled trade (GOOG) and a settled one (AAPL) at this time
        TestExpectation(
            name="a_navigation_is_filtered_by_a_boolean_true",
            query=lambda f: f.find_all(None, _BOTH_AT, [f.name(), f.trades(isSettled=True).symbol().alias("settled")]),
        ),
        TestExpectation(
            name="a_navigation_is_filtered_by_a_boolean_false",
            query=lambda f: f.find_all(None, _BOTH_AT, [f.name(), f.trades(isSettled=False).symbol().alias("unsettled")]),
        ),
        # The same, by the value of a Decimal (a measure of an account): at this time both accounts are live, Acme Corp and Beta Inc
        TestExpectation(
            name="a_navigation_is_filtered_by_a_decimal",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.measures(measureValue=decimal.Decimal("0.10")).exists()),
        ),
        TestExpectation(
            name="a_navigation_is_filtered_by_a_decimal_of_sixteen_digits",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.measures(measureValue=decimal.Decimal("12345678901234.56")).exists()),
        ),
        TestExpectation(
            name="a_navigation_is_filtered_by_a_decimal_that_no_measure_has",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.measures(measureValue=decimal.Decimal("0.11")).exists()),
        ),
        TestExpectation(
            name="a_value_is_read_through_a_navigation_filtered_by_a_decimal",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT,
                                       [f.name(), f.measures(measureValue=decimal.Decimal("0.20")).business_date().alias("on")]).order_by(f.id_().ascending()),
        ),
    ],
)

TRADE_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="aapl_with_account",
            query=lambda f: f.find_all(
                None, _AT,
                [f.account().name(), f.symbol(), f.price()],
                f.symbol().eq("AAPL"),
            ),
        ),
        TestExpectation(
            name="goog_expired",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.symbol().eq("GOOG")),
        ),
        TestExpectation(
            name="price_sum_single_active_trade",
            query=lambda f: f.find_all(None, _AT, [f.price().sum()]),
        ),
        TestExpectation(
            name="both_trades_active_in_2021",
            query=lambda f: f.find_all(
                None, "2021-06-01 12:00:00", [f.symbol()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="filter_by_is_settled_true",
            # At _AT only AAPL is active; GOOG expired 2022-01-01 and is_settled=False anyway
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.is_settled().eq(True)),
        ),
        TestExpectation(
            name="filter_by_is_settled_bare",
            # the boolean column itself is the condition, with no .eq(True)
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.is_settled()),
        ),
        # --- BooleanAttribute.is_false() ---
        TestExpectation(
            name="is_settled_is_false",
            query=lambda f: f.find_all(None, _BOTH_AT, [f.symbol()], f.is_settled().is_false()),
        ),
        # --- ~ on a boolean column, and on a condition that has one ---
        TestExpectation(
            name="filter_by_not_is_settled",
            # the boolean column negated, with no .is_false()
            query=lambda f: f.find_all(None, _BOTH_AT, [f.symbol()], ~f.is_settled()),
        ),
        TestExpectation(
            name="filter_by_not_of_a_settled_trade_under_100",
            # ~ applies to the whole condition: AAPL is settled and under 100, so it is out; GOOG is not settled, so it is in
            query=lambda f: f.find_all(None, _BOTH_AT, [f.symbol()], ~(f.is_settled() & (f.price() < 100.0))),
        ),
        # --- DateTimeAttribute comparisons (using valid_to; both trades active at _BOTH_AT) ---
        TestExpectation(
            name="valid_to_eq",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()],
                f.valid_to().eq(datetime.datetime(2022, 1, 1, 0, 0, 0)),
            ),
        ),
        TestExpectation(
            name="valid_to_gt",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()],
                f.valid_to() > datetime.datetime(2022, 6, 1, 0, 0, 0),
            ),
        ),
        TestExpectation(
            name="valid_to_lt",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()],
                f.valid_to() < datetime.datetime(2022, 6, 1, 0, 0, 0),
            ),
        ),
        TestExpectation(
            name="valid_to_ge",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()],
                f.valid_to() >= datetime.datetime(2022, 1, 1, 0, 0, 0),
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="valid_to_le",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()],
                f.valid_to() <= datetime.datetime(2022, 1, 1, 0, 0, 0),
            ),
        ),
        # --- DateTimeAttribute extract (valid_from=2020-01-01 00:00:00, only AAPL at _AT) ---
        TestExpectation(
            name="valid_from_year",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().year()]),
        ),
        # --- a date operation is compared as what it gives: a part is an integer, a moved date a date ---
        TestExpectation(
            name="filter_on_a_year",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.valid_from().year().eq(2020)),
        ),
        TestExpectation(
            name="filter_on_a_month_in_a_list",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.valid_from().month().is_in([1, 2])),
        ),
        TestExpectation(
            name="filter_on_a_difference",
            query=lambda f: f.find_all(
                None, _AT, [f.symbol()], f.valid_from().diff_days(datetime.datetime(2020, 2, 1)) >= 31),
        ),
        TestExpectation(
            name="filter_on_a_moved_datetime",
            query=lambda f: f.find_all(
                None, _AT, [f.symbol()], f.valid_from().add_days(1) > datetime.datetime(2020, 1, 1)),
        ),
        TestExpectation(
            name="filter_on_the_first_day_of_the_month",
            query=lambda f: f.find_all(
                None, _AT, [f.symbol()], f.valid_from().first_day_of_month().eq(datetime.date(2020, 1, 1))),
        ),
        TestExpectation(
            name="valid_from_month",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().month()]),
        ),
        TestExpectation(
            name="valid_from_day",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().day()]),
        ),
        TestExpectation(
            name="valid_from_hour",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().hour()]),
        ),
        TestExpectation(
            name="valid_from_minute",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().minute()]),
        ),
        TestExpectation(
            name="valid_from_second",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().second()]),
        ),
        TestExpectation(
            name="valid_from_quarter",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().quarter()]),
        ),
        TestExpectation(
            name="valid_from_week",
            # 2020-01-01 is ISO week 1
            query=lambda f: f.find_all(None, _AT, [f.valid_from().week_of_year()]),
        ),
        TestExpectation(
            name="valid_from_day_of_week",
            # 2020-01-01 is a Wednesday: ISO day 3 (Monday is 1)
            query=lambda f: f.find_all(None, _AT, [f.valid_from().day_of_week()]),
        ),
        # --- DateTimeAttribute arithmetic ---
        TestExpectation(
            name="valid_from_add_hours",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().add_hours(2)]),
        ),
        TestExpectation(
            name="valid_from_add_minutes",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().add_minutes(30)]),
        ),
        TestExpectation(
            name="valid_from_add_seconds",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().add_seconds(60)]),
        ),
        TestExpectation(
            name="valid_from_subtract_hours",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().subtract_hours(1)]),
        ),
        TestExpectation(
            name="valid_from_subtract_minutes",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().subtract_minutes(5)]),
        ),
        TestExpectation(
            name="valid_from_subtract_seconds",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().subtract_seconds(30)]),
        ),
        TestExpectation(
            name="valid_from_add_months",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().add_months(2)]),
        ),
        TestExpectation(
            name="valid_from_add_years",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().add_years(1)]),
        ),
        TestExpectation(
            name="valid_from_subtract_months",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().subtract_months(1)]),
        ),
        TestExpectation(
            name="valid_from_subtract_years",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().subtract_years(1)]),
        ),
        TestExpectation(
            name="valid_from_add_days",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().add_days(1)]),
        ),
        TestExpectation(
            name="valid_from_subtract_days",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().subtract_days(1)]),
        ),
        TestExpectation(
            name="valid_from_add_timedelta",
            query=lambda f: f.find_all(None, _AT, [f.valid_from() + datetime.timedelta(hours=2)]),
        ),
        TestExpectation(
            name="valid_from_sub_timedelta",
            query=lambda f: f.find_all(None, _AT, [f.valid_from() - datetime.timedelta(hours=1)]),
        ),
        TestExpectation(
            name="valid_from_add_timedelta_days",
            query=lambda f: f.find_all(None, _AT, [f.valid_from() + datetime.timedelta(days=1)]),
        ),
        TestExpectation(
            name="valid_from_add_timedelta_minutes",
            query=lambda f: f.find_all(None, _AT, [f.valid_from() + datetime.timedelta(minutes=30)]),
        ),
        TestExpectation(
            name="valid_from_add_timedelta_seconds",
            query=lambda f: f.find_all(None, _AT, [f.valid_from() + datetime.timedelta(seconds=30)]),
        ),
        # --- DateTimeAttribute.__eq__ dunder (vs .eq() method) ---
        TestExpectation(
            name="valid_from_eq_operator",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.valid_from() == _VALID_FROM),
        ),
        # --- BooleanAttribute.is_true() and __eq__ dunder ---
        TestExpectation(
            name="is_settled_is_true",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.is_settled().is_true()),
        ),
        TestExpectation(
            name="is_settled_eq_operator",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.is_settled() == True),  # noqa: E712 (the form itself is what is specced)
        ),
        # --- DateTimeAttribute diff ---
        TestExpectation(
            name="valid_from_diff_days",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().diff_days(datetime.datetime(2020, 2, 1))]),
        ),
        TestExpectation(
            name="valid_from_diff_months",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().diff_months(datetime.datetime(2020, 4, 1))]),
        ),
        TestExpectation(
            name="valid_from_diff_years",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().diff_years(datetime.datetime(2022, 1, 1))]),
        ),
        TestExpectation(
            name="valid_from_diff_hours",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().diff_hours(datetime.datetime(2020, 1, 2, 0, 0, 0))]),
        ),
        TestExpectation(
            name="valid_from_diff_minutes",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().diff_minutes(datetime.datetime(2020, 1, 1, 2, 0, 0))]),
        ),
        TestExpectation(
            name="valid_from_diff_seconds",
            query=lambda f: f.find_all(None, _AT, [f.valid_from().diff_seconds(datetime.datetime(2020, 1, 1, 0, 1, 0))]),
        ),
        # --- the time between two datetimes is an interval: a timedelta (GOOG is valid for 731 days, AAPL for longer) ---
        TestExpectation(
            name="interval_between_two_datetimes",
            query=lambda f: f.find_all(None, _BOTH_AT, [f.symbol(), (f.valid_to() - f.valid_from()).alias("length")],
                                       f.symbol().eq("GOOG")),
        ),
        TestExpectation(
            name="interval_compared_with_a_timedelta",
            query=lambda f: f.find_all(None, _BOTH_AT, [f.symbol()], (f.valid_to() - f.valid_from()) > datetime.timedelta(days=731)),
        ),
        TestExpectation(
            name="interval_compared_with_a_timedelta_that_none_exceeds",
            query=lambda f: f.find_all(None, _BOTH_AT, [f.symbol()], (f.valid_to() - f.valid_from()) < datetime.timedelta(days=731)),
        ),
        TestExpectation(
            name="interval_against_a_datetime",
            query=lambda f: f.find_all(None, _BOTH_AT, [(f.valid_to() - datetime.datetime(2021, 1, 1)).max().alias("longest")],
                                       f.symbol().eq("GOOG")),
        ),
        TestExpectation(
            name="interval_smallest",
            query=lambda f: f.find_all(None, _BOTH_AT, [(f.valid_to() - f.valid_from()).min().alias("shortest")]),
        ),
    ],
)

# Trade -> Account -> Branch, where Account is milestoned and the Branch column is the only thing projected from
# it: the Account join is an ancestor that no projected column hangs off directly, and it must still be
# constrained to the version applicable at the query time. The Account node is shared between queries, so the
# order matters: account_name_in_2021 leaves a 2021 filter on it that the later 2023 queries must not inherit.
TRADE_MULTI_HOP_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="account_name_in_2021",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account().name()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="ancestor_join_is_milestoned",
            # Without a milestoning condition on the Account join both account versions match: London and New York
            query=lambda f: f.find_all(
                None, _AT, [f.symbol(), f.account().branch().city()], f.symbol().eq("AAPL")
            ),
        ),
        TestExpectation(
            name="ancestor_join_follows_the_query_time",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account().branch().city()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            # the branch of an account is optional (0..1): a pattern on its city is written IS NOT NULL AND ... LIKE in the WHERE, and the dates of the milestoned join to the
            # account, which the branch is read through, are the dates only. Acme Ltd's branch is London in 2021
            name="a_pattern_through_an_optional_navigation_of_a_milestoned_join_is_guarded_in_the_where_and_not_in_the_dates",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account().branch().city()], f.account().branch().city().starts_with("Lon")
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="ancestor_join_keeps_its_filter_kwargs",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account(name="Acme Ltd").branch().city()], f.symbol().eq("AAPL")
            ),
        ),
        TestExpectation(
            name="ancestor_join_filter_kwargs_apply_at_the_query_time",
            # no version of the account named 'Acme Ltd' is live in 2023, so the branch isn't found
            query=lambda f: f.find_all(
                None, _AT, [f.symbol(), f.account(name="Acme Ltd").branch().city()], f.symbol().eq("AAPL")
            ),
        ),
        TestExpectation(
            name="a_filter_on_a_milestoned_navigation_applies_at_the_query_time",
            query=lambda f: f.find_all(
                None, _BOTH_AT,
                [f.symbol(), f.account().filter(lambda each: each.name().eq("Acme Ltd")).branch().city()],
                f.symbol().eq("AAPL"),
            ),
        ),
        TestExpectation(
            name="a_filter_on_a_milestoned_navigation_that_no_live_version_holds_leaves_nothing_below_it",
            query=lambda f: f.find_all(
                None, _AT,
                [f.symbol(), f.account().filter(lambda each: each.name().eq("Acme Ltd")).branch().city()],
                f.symbol().eq("AAPL"),
            ),
        ),
    ],
)

# exists() / not_exists() join the related table, so the join has to be constrained to the version of the related
# row applicable at the query time, like any other join. Account 1 has two versions, so an unconstrained join
# returns each of its trades twice; account 2 only becomes live after MSFT does, so an unconstrained join
# wrongly finds an account for MSFT while it has none.
TRADE_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="exists_returns_each_trade_once",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.account().exists()),
        ),
        TestExpectation(
            name="exists_returns_each_trade_once_in_2021",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()], f.account().exists()
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="exists_excludes_trade_whose_account_is_not_yet_live",
            query=lambda f: f.find_all(None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().exists()),
        ),
        TestExpectation(
            name="not_exists_finds_trade_whose_account_is_not_yet_live",
            query=lambda f: f.find_all(None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().not_exists()),
        ),
        TestExpectation(
            name="exists_once_the_account_is_live",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()], f.account().exists()
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="not_exists_is_empty_once_the_account_is_live",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()], f.account().not_exists()),
        ),
        TestExpectation(
            name="exists_through_a_milestoned_ancestor",
            query=lambda f: f.find_all(None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().branch().exists()),
        ),
        TestExpectation(
            name="exists_combined_with_a_filter",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()],
                f.account().exists().and_(f.symbol().eq("AAPL")),
            ),
        ),
    ],
)

# or_() combines filters like and_(), and a chain is read left to right: each call takes everything before it as
# its left side. With both trades live (AAPL 84.11 on account 1, MSFT 300.0 on account 2), a wrong grouping or an OR
# treated as an AND changes which symbols come back.
TRADE_OR_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="or_returns_rows_matching_either_side",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("AAPL").or_(f.symbol().eq("MSFT")),
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="or_where_only_the_right_side_matches",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("NOSUCH").or_(f.symbol().eq("MSFT")),
            ),
        ),
        TestExpectation(
            name="or_where_neither_side_matches",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("NOSUCH").or_(f.symbol().eq("ALSONOSUCH")),
            ),
        ),
        TestExpectation(
            name="or_on_different_properties",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("NOSUCH").or_(f.price() > 200.0),
            ),
        ),
        TestExpectation(
            name="or_then_and_applies_the_and_to_the_whole_or",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("AAPL").or_(f.symbol().eq("MSFT")).and_(f.price() > 200.0),
            ),
        ),
        TestExpectation(
            name="and_then_or_applies_the_or_to_the_whole_and",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("AAPL").and_(f.price() > 1000.0).or_(f.symbol().eq("MSFT")),
            ),
        ),
        TestExpectation(
            name="or_chain_of_three",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.symbol().eq("AAPL").or_(f.symbol().eq("GOOG")).or_(f.symbol().eq("MSFT")),
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="or_across_a_property_and_a_related_property",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.account().name().eq("Beta Inc").or_(f.symbol().eq("AAPL")),
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="or_where_only_the_related_property_matches",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()],
                f.account().name().eq("Beta Inc").or_(f.symbol().eq("NOSUCH")),
            ),
        ),
        TestExpectation(
            name="exists_or_a_filter",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()],
                f.account().exists().or_(f.symbol().eq("MSFT")),
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="not_exists_or_a_filter",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()],
                f.account().not_exists().or_(f.symbol().eq("NOSUCH")),
            ),
        ),
    ],
)

# is_none() / is_not_none() read a column through the join, so the join has to be constrained to the version of
# the related row applicable at the query time. With the same data as the exists() specs: an unconstrained join
# returns each of account 1's trades twice and finds a name for MSFT while its account is not yet live.
TRADE_IS_NONE_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="is_not_none_returns_each_trade_once",
            query=lambda f: f.find_all(None, _AT, [f.symbol()], f.account().name().is_not_none()),
        ),
        TestExpectation(
            name="is_none_finds_trade_whose_account_is_not_yet_live",
            query=lambda f: f.find_all(None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().name().is_none()),
        ),
        TestExpectation(
            name="is_not_none_excludes_trade_whose_account_is_not_yet_live",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().name().is_not_none()
            ),
        ),
        TestExpectation(
            name="is_none_is_empty_once_the_account_is_live",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()], f.account().name().is_none()),
        ),
        TestExpectation(
            name="is_not_none_once_the_account_is_live",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()], f.account().name().is_not_none()
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="is_none_through_a_milestoned_ancestor",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().branch().city().is_none()
            ),
        ),
        TestExpectation(
            name="is_not_none_through_a_milestoned_ancestor",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()], f.account().branch().city().is_not_none()
            ),
        ),
        TestExpectation(
            name="is_none_combined_with_a_filter",
            query=lambda f: f.find_all(
                None, _MSFT_WITHOUT_LIVE_ACCOUNT_AT, [f.symbol()],
                f.account().name().is_none().and_(f.symbol().eq("MSFT")),
            ),
        ),
    ],
)

# Trade.instrument comes from the one-way TradeInstrument association: the trade's instrument is a navigation from the
# trade only, and the instrument has no accessor back to its trades. The instrument table is milestoned, so the join is
# anchored to the processing time of the query like the other association joins are.
TRADE_ONE_WAY_ASSOCIATION_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="one_way_association_reads_through_to_the_instrument",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.instrument().price()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="one_way_association_join_is_anchored_to_the_query_time",
            # GOOG's trade and its instrument both expired on 2022-01-01, so only AAPL is live
            query=lambda f: f.find_all(None, _AT, [f.symbol(), f.instrument().price()]),
        ),
        TestExpectation(
            name="one_way_association_can_be_filtered_on",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol()], f.instrument().price() > 1000.0
            ),
        ),
        TestExpectation(
            name="one_way_association_is_read_with_the_association",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.instrument().price(), f.account().name()]
            ).order_by(f.symbol().ascending()),
        ),
    ],
)

# A navigation can be given its own processing time, which it and the navigations below it use instead of the query's.
# At _BOTH_AT, account 1 is 'Acme Ltd' (London); at _AT it is 'Acme Corp' (New York).
TRADE_NAVIGATION_DATE_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="navigation_given_its_own_processing_time_uses_it",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account(processing_time=_AT).name()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="navigation_without_a_time_of_its_own_uses_the_querys",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account().name()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="sibling_navigation_keeps_the_querys_time",
            # the instrument is read at _BOTH_AT while the account is read at _AT
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account(processing_time=_AT).name(), f.instrument().price()]
            ).order_by(f.symbol().ascending()),
        ),
        TestExpectation(
            name="a_call_with_a_time_does_not_change_the_plain_accessor",
            query=lambda f: _call_with_a_time_then_plain(f),
        ),
        TestExpectation(
            name="navigation_time_given_as_a_datetime",
            query=lambda f: f.find_all(
                None, _BOTH_AT, [f.symbol(), f.account(processing_time=datetime.datetime(2023, 12, 1, 12, 0, 0)).name()]
            ).order_by(f.symbol().ascending()),
        ),
    ],
)


def _call_with_a_time_then_plain(f):
    f.account(processing_time=_AT)  # the finder's own accessor is shared, so this must not leave a date on it
    return f.find_all(None, _BOTH_AT, [f.symbol(), f.account().name()]).order_by(f.symbol().ascending())


# Branch has no milestoning of its own, but the accounts it reaches do, so a query of branches has no time: the time is
# given to the accounts, as in branch.accounts(processing_time=at).
BRANCH_FINDER_SPECS = FinderSpec(
    finder_name="BranchFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="non_milestoned_root_reads_a_milestoned_navigation_at_the_time_it_is_given",
            # At _AT, 'Acme Corp' is New York's only account: London's 'Acme Ltd' expired on 2022-01-01
            query=lambda f: f.find_all([f.city(), f.accounts(processing_time=_AT).name()])
                             .order_by(f.city().ascending()),
        ),
        TestExpectation(
            name="non_milestoned_root_reads_the_earlier_version_at_an_earlier_time",
            query=lambda f: f.find_all([f.city(), f.accounts(processing_time=_BOTH_AT).name()])
                             .order_by(f.city().ascending()),
        ),
        # On _MSFT_WITH_LIVE_ACCOUNT_AT New York has two accounts, Acme Corp and Beta Inc, and London none. A navigation that is
        # written again with the same arguments is the same step, so one join answers the filter and the column, as when the
        # step is held in a variable: the filter keeps Beta Inc and the column is read from it. Were there a join for each, the
        # column would be read from each of the two accounts for the one that the filter kept.
        TestExpectation(
            name="the_same_dated_navigation_written_twice_is_one_join",
            query=lambda f: f.find_all([f.city(), f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name()],
                                       f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name().eq("Beta Inc")),
        ),
        # The same navigation at another time is another step, with a join of its own: New York has no account on _BOTH_AT,
        # so the column is missing for the row that the filter kept.
        TestExpectation(
            name="a_navigation_at_another_time_is_another_join",
            query=lambda f: f.find_all([f.city(), f.accounts(processing_time=_BOTH_AT).name()],
                                       f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name().eq("Beta Inc")),
        ),
        # A path of two to-many steps, written again for the column, is the same two steps: the branch's accounts at the time, and the
        # trades of each. On _MSFT_WITH_LIVE_ACCOUNT_AT New York has Acme Corp, with its trade AAPL, and Beta Inc, with MSFT. The filter
        # keeps MSFT, and the column is read from the same trade, so the one row is New York, Beta Inc, MSFT; were each path a join of
        # its own the column would be read from each of the two trades.
        TestExpectation(
            name="the_same_path_of_two_steps_written_twice_is_the_same_joins",
            query=lambda f: f.find_all(
                [f.city(), f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name(),
                 f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).trades().symbol()],
                f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).trades().symbol().eq("MSFT")),
        ),
        # The second step with a time of its own, written twice with the same time, is one step. On _BOTH_AT Acme Corp's account has the
        # trades AAPL and GOOG and Beta Inc's none yet: the filter keeps GOOG and the column is read from it, so one row.
        TestExpectation(
            name="the_second_step_given_its_own_time_written_twice_is_one_join",
            query=lambda f: f.find_all(
                [f.city(), f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name(),
                 f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).trades(processing_time=_BOTH_AT).symbol()],
                f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).trades(processing_time=_BOTH_AT).symbol().eq("GOOG")),
        ),
        # The accounts are one step, but the trades of the filter are at _BOTH_AT and those of the column at the time of the accounts, so
        # they are two steps. Acme Corp's trade at _BOTH_AT is GOOG, which the filter keeps, and at the time of the accounts it is AAPL.
        TestExpectation(
            name="the_second_step_given_another_time_is_another_join",
            query=lambda f: f.find_all(
                [f.city(), f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name(),
                 f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).trades().symbol()],
                f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).trades(processing_time=_BOTH_AT).symbol().eq("GOOG")),
        ),
        # A step written in a sort that comes after the query is the same step as the query's when it says the same: the sort
        # reads the account that the filter kept, not another of the two that New York has, so there is one row. A step that reads the rows of
        # the sorted query (the filter on the city) reads the query as it is, so it is there that a second join would repeat the row.
        TestExpectation(
            name="a_sort_of_the_step_the_filter_reads_is_the_same_join",
            query=lambda f: f.find_all([f.city(), f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name()],
                                       f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name().eq("Beta Inc"))
            .order_by(f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).id_().ascending())
            .filter(lambda row: row.city.eq("New York")),
        ),
        # A navigation given a value to filter by (name="Beta Inc") is not the one given only the time: the filter reads the
        # one account that the value keeps and the column reads both, so the row that the filter kept is there for each.
        TestExpectation(
            name="a_navigation_given_other_arguments_is_another_join",
            query=lambda f: f.find_all([f.city(), f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name()],
                                       f.accounts(name="Beta Inc", processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name().eq("Beta Inc"))
            .order_by(f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).name().ascending()),
        ),
    ],
)

def _branch_accounts_exist_or_not(f):
    accounts = f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT)
    return f.find_all([f.city()], accounts.exists().or_(accounts.not_exists())).order_by(f.city().ascending())


def _branch_value_read_through_the_accounts_that_exist(f):
    accounts = f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT)
    return f.find_all([f.city(), accounts.name()], accounts.exists()).order_by(accounts.name().ascending())


BRANCH_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="BranchFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="exists_to_many_is_one_row_however_many_rows_match",
            query=lambda f: f.find_all([f.city()], f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).exists()),
        ),
        TestExpectation(
            name="exists_to_many_counts_a_row_once",
            query=lambda f: f.find_all([count_all()], f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).exists()),
        ),
        TestExpectation(
            name="not_exists_to_many_is_a_row_with_no_match",
            query=lambda f: f.find_all([f.city()], f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).not_exists()),
        ),
        TestExpectation(
            name="exists_and_not_exists_on_one_step_cover_every_row_once",
            query=_branch_accounts_exist_or_not,
        ),
        TestExpectation(
            name="the_step_is_milestoned_inside_the_sub_select_with_the_time_it_is_given",
            # London's account at _BOTH_AT, 'Acme Ltd', has expired by now: the milestoning is inside the sub-select, with
            # the time the step was given
            query=lambda f: f.find_all([f.city()], f.accounts(processing_time=_BOTH_AT).exists()),
        ),
        TestExpectation(
            name="reading_a_value_through_the_step_keeps_a_row_for_each_match",
            # A value read through the step is a row for each account, and exists() then holds for an account in the result
            query=_branch_value_read_through_the_accounts_that_exist,
        ),
    ],
)


# A desk has accounts, milestoned in processing time: at _MSFT_WITH_LIVE_ACCOUNT_AT Equities has two ('Acme Corp' and
# 'Beta Inc'), and Rates and Credit have none; at _BOTH_AT Rates has 'Acme Ltd'. Desk has no milestoning of its own, so
# the time is given to the accounts.
DESK_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="DeskFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="exists_to_many_is_one_row_however_many_rows_match",
            query=lambda f: f.find_all([f.name()], f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).exists()),
        ),
        TestExpectation(
            name="not_exists_to_many_is_a_row_with_no_match",
            query=lambda f: f.find_all([f.name()], f.accounts(processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).not_exists())
            .order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="a_step_given_a_value_filters_inside_the_sub_select",
            # A step given a value, as in accounts(name="Beta Inc"), is a condition on the accounts: it is inside the
            # sub-select, and the step is still one row for a desk however many accounts match
            query=lambda f: f.find_all(
                [f.name()], f.accounts(name="Beta Inc", processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).exists()),
        ),
        TestExpectation(
            name="a_step_given_a_value_that_matches_no_current_row_is_no_row",
            # 'Acme Ltd' has expired by now, so no desk has an account of that name
            query=lambda f: f.find_all(
                [f.name()], f.accounts(name="Acme Ltd", processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).exists()),
        ),
        TestExpectation(
            name="not_exists_with_a_step_given_a_value",
            query=lambda f: f.find_all(
                [f.name()], f.accounts(name="Beta Inc", processing_time=_MSFT_WITH_LIVE_ACCOUNT_AT).not_exists()
            ).order_by(f.name().ascending()),
        ),
        TestExpectation(
            name="the_step_is_milestoned_inside_the_sub_select",
            query=lambda f: f.find_all([f.name()], f.accounts(processing_time=_BOTH_AT).exists()),
        ),
    ],
)

# An account has positions, which have a business date and are milestoned in processing time. With no business date every
# position is found: at _MSFT_WITH_LIVE_ACCOUNT_AT Acme has three (100, 200 and 100) and Beta none.
_POSITIONS_RECORDED_AT = "2023-02-01 12:00:00"

ACCOUNT_POSITION_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="AccountFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="exists_to_many_is_one_row_however_many_rows_match",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.positions().exists()),
        ),
        TestExpectation(
            name="exists_to_many_counts_a_row_once",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [count_all()], f.positions().exists()),
        ),
        TestExpectation(
            name="not_exists_to_many_is_a_row_with_no_match",
            query=lambda f: f.find_all(None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.positions().not_exists()),
        ),
        TestExpectation(
            name="a_step_given_a_value_that_matches_several_rows_is_one_row",
            # Two of Acme's positions have quantity 100: the value matches two rows, and the step is one row
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.positions(quantity=100.0).exists()
            ),
        ),
        TestExpectation(
            name="a_step_given_a_value_that_matches_several_rows_counts_a_row_once",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [count_all()], f.positions(quantity=100.0).exists()
            ),
        ),
        TestExpectation(
            name="a_step_given_a_value_filters_inside_the_sub_select",
            # Only the 200 on 2023-01-16 matches, and the step is still one row for the account
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()], f.positions(quantity=200.0).exists()
            ),
        ),
        TestExpectation(
            name="a_step_with_its_own_business_date_uses_it_inside_the_sub_select",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()],
                f.positions(business_date=datetime.date(2023, 1, 16)).exists(),
            ),
        ),
        TestExpectation(
            name="a_step_with_a_business_date_with_no_position_is_no_row",
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()],
                f.positions(business_date=datetime.date(2023, 2, 1)).exists(),
            ),
        ),
        TestExpectation(
            name="a_step_with_its_own_processing_time_uses_it_inside_the_sub_select",
            # The 90 position on 2023-01-15 was replaced by the 100 on that day; before that it is the one found
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name()],
                f.positions(processing_time="2023-01-12 12:00:00").exists(),
            ),
        ),
        TestExpectation(
            name="two_to_many_steps_do_not_multiply_each_other",
            # Acme has one live trade (AAPL) and two positions here: two rows as joins
            query=lambda f: f.find_all(
                None, _POSITIONS_RECORDED_AT, [f.name()], f.trades().exists().and_(f.positions().exists())
            ),
        ),
        TestExpectation(
            name="reading_a_value_through_the_step_keeps_a_row_for_each_match",
            # A value read through the step is a row for each position, and exists() then holds for a position in the result
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.name(), f.positions().quantity()], f.positions().exists()
            ).order_by(f.positions().quantity().ascending()),
        ),
    ],
)

POSITION_DESK_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="ContractualPositionFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="exists_to_many_through_to_one_steps_is_one_row_per_position",
            # position -> account -> desk are to-one; the accounts of the desk are to-many. Equities has two accounts,
            # so a join would repeat each position.
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.quantity()], f.account().desk().accounts().exists()
            ).order_by(f.quantity().ascending()),
        ),
    ],
)

TRADE_TO_MANY_EXISTS_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="exists_to_many_through_to_one_steps_is_one_row_per_trade",
            # trade -> account -> branch are to-one; the accounts of the branch are to-many. New York has two accounts,
            # so a join would repeat each of its trades.
            query=lambda f: f.find_all(
                None, _MSFT_WITH_LIVE_ACCOUNT_AT, [f.symbol()], f.account().branch().accounts().exists()
            ).order_by(f.symbol().ascending()),
        ),
    ],
)

TRADE_VIEW_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="view_of_root_columns_adds_the_validity_columns",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.price()])
            .to_view("trade_prices", "reporting"),
        ),
        # the description of each property that is a column of the view becomes the COMMENT of that column, after the view is created
        TestExpectation(
            name="a_view_comments_its_columns_with_the_descriptions_of_their_properties",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.price(), (f.price() * 2).alias("double_price", "The price after the 2x markup")])
            .to_view("trade_prices_commented", "reporting"),
        ),
        # a materialized view stores its rows: it is read as a view is, and made by the backends that have one (PostgreSQL, Oracle)
        TestExpectation(
            name="a_materialized_view_is_read_like_a_view",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.price()])
            .to_view("trade_prices_stored", "reporting").materialized(),
        ),
        # the group by of the view it is made from is kept: the view is still grouped by the validity columns too
        TestExpectation(
            name="a_grouped_materialized_view_groups_by_the_validity_columns_too",
            query=lambda f: f.find_all(None, None, [f.account().name(), f.price().sum()])
            .group_by(f.account().name()).to_view("account_totals_stored", "reporting").materialized(),
        ),
        # the description given to an alias is the comment of its column, and replaces the description of the property it reads
        TestExpectation(
            name="the_description_of_an_alias_replaces_that_of_its_property",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.price().alias("execution_price", "The price the trade was executed at, before fees")])
            .to_view("trade_prices_described", "reporting"),
        ),
        TestExpectation(
            name="each_trade_sees_the_account_applicable_when_it_was_recorded",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.account().name()])
            .to_view("trade_account", "reporting"),
        ),
        TestExpectation(
            name="an_ancestor_nothing_projects_is_pinned_too",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.account().branch().city()])
            .to_view("trade_branch", "reporting"),
        ),
        TestExpectation(
            name="filter_on_a_root_column",
            query=lambda f: f.find_all(None, None, [f.account().name()], f.symbol().eq("GOOG"))
            .to_view("goog_account", "reporting"),
        ),
        TestExpectation(
            name="filter_on_a_joined_column",
            query=lambda f: f.find_all(None, None, [f.symbol()], f.account().name().is_not_none())
            .to_view("trades_with_account", "reporting"),
        ),
        TestExpectation(
            # a window function keeps every row, so there is no grouping by the validity columns
            name="a_view_with_a_window_function_keeps_every_row",
            query=lambda f: f.find_all(None, None, [f.symbol(), f.symbol().rank(method="first", order_by=[f.symbol().ascending()]).alias("n")])
            .to_view("numbered", "reporting"),
        ),
        # Aggregates and group_by come from the same builder. A grouped view also groups by the validity columns,
        # so AAPL and GOOG, which are valid over different periods, are separate groups.
        TestExpectation(
            name="grouped_view_groups_by_the_validity_columns_too",
            query=lambda f: f.find_all(None, None, [f.account().name(), f.price().sum()])
            .group_by(f.account().name()).to_view("account_totals", "reporting"),
        ),
    ],
)

CONTRACTUAL_POSITION_FINDER_SPECS = FinderSpec(
    finder_name="ContractualPositionFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="position_jan15_current",
            query=lambda f: f.find_all("2023-01-15", _AT, [f.quantity(), f.npv()]),
        ),
        TestExpectation(
            name="position_jan16_current",
            query=lambda f: f.find_all("2023-01-16", _AT, [f.quantity(), f.npv()]),
        ),
        TestExpectation(
            name="position_jan15_before_update",
            query=lambda f: f.find_all("2023-01-15", "2023-01-12 12:00:00", [f.quantity()]),
        ),
        TestExpectation(
            name="range_jan15_jan16",
            query=lambda f: f.find_for_date_range(
                "2023-01-15", "2023-01-16", _AT, [f.quantity()]
            ).order_by(f.quantity().ascending()),
        ),
        TestExpectation(
            name="range_jan15_only",
            query=lambda f: f.find_for_date_range(
                "2023-01-15", "2023-01-15", _AT, [f.quantity()]
            ),
        ),
        # The rows: the 15th was 90 until 2023-01-15, then 100; the 16th (200) was recorded on 2023-01-16, the 17th (100) on 2023-01-17.
        TestExpectation(
            # at noon on the 12th only the 90 had been recorded: the version that was replaced, and not the 16th, which did not exist yet
            name="range_jan15_jan16_before_update",
            query=lambda f: f.find_for_date_range(
                "2023-01-15", "2023-01-16", "2023-01-12 12:00:00", [f.quantity()]
            ).order_by(f.quantity().ascending()),
        ),
        TestExpectation(
            # at noon on the 15th the 15th is 100 and the 16th and 17th are not yet recorded
            name="range_jan15_jan17_after_the_update_and_before_the_next_days",
            query=lambda f: f.find_for_date_range(
                "2023-01-15", "2023-01-17", "2023-01-15 12:00:00", [f.quantity()]
            ).order_by(f.quantity().ascending()),
        ),
        TestExpectation(
            # at noon on the 16th the 15th and the 16th are recorded and the 17th is not
            name="range_jan15_jan17_before_the_last_day",
            query=lambda f: f.find_for_date_range(
                "2023-01-15", "2023-01-17", "2023-01-16 12:00:00", [f.quantity()]
            ).order_by(f.quantity().ascending()),
        ),
        TestExpectation(
            name="range_before_data",
            query=lambda f: f.find_for_date_range(
                "2023-01-01", "2023-01-14", _AT, [f.quantity()]
            ),
        ),
    ],
)


_ONE = decimal.Decimal("1")

# The realized profit and loss of an account on a business date, as of a processing time. The rows (the value is a DECIMAL(18,2)):
#     2023-01-15 account 1   1250.75  (the 1000.50 it was before 2023-01-15 is superseded)
#     2023-01-16 account 1   -310.20
#     2023-01-16 account 2      0.10
#     2023-01-17 account 1      0.20
#     2023-01-17 account 2  12345678901234.56  (16 digits: more than a double holds exactly)
#     2023-01-18 account 1      2.50   (a tie of rounding: half to even is 2, half away from zero is 3)
#     2023-01-18 account 2     -2.50
#     2023-01-19 account 1   none      (a measure with no value)
# The specs of the first three dates read up to 2023-01-17 and are not changed by the rows after it.
FINANCIAL_MEASURE_FINDER_SPECS = FinderSpec(
    finder_name="FinancialMeasureFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="measure_on_jan15_current",
            query=lambda f: f.find_all("2023-01-15", _AT, [f.measure_type(), f.measure_value()]),
        ),
        TestExpectation(
            name="measure_on_jan15_before_update",
            query=lambda f: f.find_all("2023-01-15", "2023-01-12 12:00:00", [f.measure_value()]),
        ),
        TestExpectation(
            name="a_value_with_16_digits_is_exact",
            query=lambda f: f.find_all("2023-01-17", _AT, [f.measure_value()], f.measure_value() > 1000000),
        ),
        # 0.10 + 0.20 is 0.30 as a decimal: as a double it is 0.30000000000000004
        TestExpectation(
            name="a_sum_of_decimals_has_no_rounding_error",
            query=lambda f: f.find_for_date_range("2023-01-16", "2023-01-17", _AT, [f.measure_value().sum()], f.measure_value() < _ONE),
        ),
        TestExpectation(
            name="sum_of_every_measure",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [f.measure_value().sum()]),
        ),
        TestExpectation(
            name="smallest_and_largest_measure",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [f.measure_value().min(), f.measure_value().max()]),
        ),
        TestExpectation(
            name="measures_largest_first",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [f.measure_value()]).order_by(f.measure_value().descending()),
        ),
        TestExpectation(
            name="a_decimal_is_equal_to_a_decimal",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [f.measure_value()], f.measure_value().eq(decimal.Decimal("0.10"))),
        ),
        TestExpectation(
            name="a_decimal_is_in_a_list_of_decimals",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [f.measure_value()],
                                                  f.measure_value().is_in([decimal.Decimal("0.10"), decimal.Decimal("0.20")])).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            name="a_decimal_is_in_a_list_with_a_missing_value_in_the_data",
            # 2.50 and -2.50, not the measure that has no value (2023-01-19)
            query=lambda f: f.find_for_date_range("2023-01-18", "2023-01-19", _AT, [f.measure_value()],
                                                  f.measure_value().is_in([decimal.Decimal("2.50"), decimal.Decimal("-2.50")])).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            name="a_decimal_is_not_in_a_list_and_matches_a_missing_value",
            query=lambda f: f.find_for_date_range("2023-01-18", "2023-01-19", _AT, [f.measure_value()],
                                                  f.measure_value().is_not_in([decimal.Decimal("2.50")])).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            name="average_of_every_measure",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [f.measure_value().average()]),
            approximate=True,
        ),
        TestExpectation(
            name="the_measure_of_each_account",
            # the name is the account's when the measure was made: account 2 is not in the account master until 2024
            query=lambda f: f.find_all("2023-01-16", _AT, [f.account().name(), f.measure_value()], f.measure_value() < 0),
        ),
        # --- The functions of a Decimal: the rows after 2023-01-17 are the cases that break them (a tie of rounding, a negative, no value) ---
        TestExpectation(
            name="abs_ceil_and_floor_of_a_decimal",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value(), f.measure_value().abs().alias("abs"), f.measure_value().ceil().alias("ceil"), f.measure_value().floor().alias("floor"),
            ], f.measure_value() < 1000).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            # a tie is rounded to the even number (2.50 to 2, -2.50 to -2, 1250.75 to 1250.8); a negative number of places rounds the tens, even for the 16 digit value
            name="round_of_a_decimal_to_places_that_include_ties_and_tens",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value(), f.measure_value().round().alias("whole"), f.measure_value().round(1).alias("tenths"), f.measure_value().round(-1).alias("tens"),
            ], f.measure_value().is_not_none()).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            name="arithmetic_of_a_decimal_with_a_decimal_and_an_integer_is_exact",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value(), (f.measure_value() + decimal.Decimal("0.05")).alias("plus"), (f.measure_value() - 1).alias("minus"),
                (f.measure_value() * decimal.Decimal("1.1")).alias("times"), (f.measure_value() + f.measure_value()).alias("twice"),
            ], f.measure_value().is_not_none()).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            # engines give a decimal of their own scale, or a double, for a division: they agree to 1e-9
            name="division_of_a_decimal_by_an_integer_and_by_a_decimal",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value(), (f.measure_value() / 4).alias("quarter"), (f.measure_value() / decimal.Decimal("0.3")).alias("over_three_tenths"),
            ], f.measure_value().is_not_none()).order_by(f.measure_value().ascending()),
            approximate=True,
        ),
        TestExpectation(
            # the modulo is never negative, as in mathematics: -2.50 mod 2 is 1.50
            name="mod_of_a_decimal_is_never_negative",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [f.measure_value(), f.measure_value().mod(2).alias("rest")],
                                                  f.measure_value().is_not_none()).order_by(f.measure_value().ascending()),
        ),
        TestExpectation(
            name="power_square_root_exponential_and_logarithm_of_a_positive_decimal",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value(), f.measure_value().power(2).alias("squared"), f.measure_value().sqrt().alias("root"),
                f.measure_value().exp().alias("exp"), f.measure_value().log().alias("log"),
            ], (f.measure_value() > 0).and_(f.measure_value() < 1000)).order_by(f.measure_value().ascending()),
            approximate=True,
        ),
        TestExpectation(
            # the sample and the population versions, of the six values under 5000 (the 16 digit value would hide the rest)
            name="standard_deviation_and_variance_of_decimals",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value().std().alias("std"), f.measure_value().var().alias("var"),
                f.measure_value().std(ddof=0).alias("std_population"), f.measure_value().var(ddof=0).alias("var_population"),
            ], f.measure_value() < 5000),
            approximate=True,
        ),
        TestExpectation(
            # the median of an even number of values is between the two in the middle, or the one nearest to it that is there
            name="quantiles_of_decimals_interpolated_and_nearest",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.measure_value().quantile(0.5).alias("median"), f.measure_value().quantile(0.25).alias("lower_quartile"),
                f.measure_value().percentile(0.9).alias("p90"), f.measure_value().quantile(0.5, method="inverted_cdf").alias("nearest_median"),
            ], f.measure_value() < 5000),
            approximate=True,
        ),
        TestExpectation(
            name="a_missing_decimal_is_filled_and_a_function_of_it_is_missing",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-19", _AT, [
                f.business_date(), f.measure_value(), f.measure_value().fill_null(0).alias("filled"), f.measure_value().abs().alias("abs"),
            ]).order_by(f.business_date().ascending(), f.measure_value().ascending()),
        ),
    ],
)


# Windows over the measures of an account (see FINANCIAL_MEASURE_FINDER_SPECS for the rows): the running totals are sums of decimals, which a double would not add exactly.
FINANCIAL_MEASURE_WINDOW_FINDER_SPECS = FinderSpec(
    finder_name="FinancialMeasureFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        # account 1: 1250.75, then -310.20, then 0.20; account 2 (whose name is not in the account master yet): 0.10, then 12345678901234.56
        TestExpectation(
            name="a_running_sum_of_decimals_in_each_account_has_no_rounding_error",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [
                f.business_date(), f.measure_value(),
                f.measure_value().sum().over(partition_by=[f.account().name()], order_by=[f.business_date().ascending()]).alias("running"),
            ]).order_by(f.business_date().ascending(), f.measure_value().ascending()),
        ),
        # the measures of two accounts on one date tie in the ordering, so each of them has the running sum of both
        TestExpectation(
            name="a_running_sum_of_decimals_gives_rows_that_tie_the_same_sum",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [
                f.business_date(), f.measure_value(),
                f.measure_value().sum().over(order_by=[f.business_date().ascending()]).alias("running"),
            ]).order_by(f.business_date().ascending(), f.measure_value().ascending()),
        ),
        TestExpectation(
            name="a_running_minimum_and_maximum_of_decimals",
            query=lambda f: f.find_for_date_range("2023-01-15", "2023-01-17", _AT, [
                f.business_date(), f.measure_value(),
                f.measure_value().min().over(order_by=[f.business_date().ascending()]).alias("smallest"),
                f.measure_value().max().over(order_by=[f.business_date().ascending()]).alias("largest"),
            ]).order_by(f.business_date().ascending(), f.measure_value().ascending()),
        ),
    ],
)

# GOOG is valid for 731 days, AAPL for the rest of time: a running minimum of the interval, from GOOG, is 731 days for both
TRADE_WINDOW_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="a_running_minimum_of_an_interval",
            query=lambda f: f.find_all(None, _BOTH_AT, [
                f.symbol(), (f.valid_to() - f.valid_from()).min().over(order_by=[f.symbol().descending()]).alias("shortest"),
            ]).order_by(f.symbol().ascending()),
        ),
    ],
)
