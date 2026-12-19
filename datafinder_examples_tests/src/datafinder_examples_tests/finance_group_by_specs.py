"""
Test specifications for group_by aggregate queries using finance_mapping.md.

Uses a different dataset from finance_specs.py — multiple accounts and trades
to exercise group_by with average().

    ref_data.account_master — ID INT, ACCT_NAME VARCHAR
    ref_data.price          — SYM VARCHAR, PRICE DOUBLE, in_z TIMESTAMP, out_z TIMESTAMP
    trading.trades          — sym VARCHAR, price DOUBLE, is_settled BOOLEAN,
                              account_id INT, in_z TIMESTAMP, out_z TIMESTAMP
"""
from typing import Callable


from datafinder import exists, when
from datafinder_examples_tests.spec import FinderSpec, TestExpectation

FINANCE_MAPPING = "finance_mapping.md"

_AT = "2030-01-01 00:00:00"

def _trades(f):
    """Each trade as a row of a relation: ``account``, ``sym`` and ``price``."""
    return f.find_all(None, _AT, [f.account().name().alias("account"), f.symbol().alias("sym"), f.price().alias("price")])


def _expensive_trades(f):
    trades = _trades(f)
    expensive = trades.filter(lambda r: r.price > 250.0)
    return expensive.order_by(expensive["price"].ascending())


def _expensive_trades_by_a_boolean_column(f):
    """The condition is a boolean column of the result, as it stands, with no ``.is_true()``: a condition is that column, or ``&`` of it."""
    flagged = _trades(f).extend(expensive=lambda r: r.price > 250.0)
    expensive = flagged.filter(lambda r: r.expensive).select("account", "sym", "price")
    return expensive.order_by(expensive["price"].ascending())


def _top_trade_per_account(f):
    """A window function adds the highest price of the account to each trade, and a filter keeps the trade at that price."""
    trades = _trades(f)
    with_top = trades.extend(top=lambda r: r.price.max().over(partition_by=[r.account]))
    top = with_top.filter(lambda r: r.price == r.top).select("account", "sym", "price")
    return top.order_by(top["account"].ascending())


def _most_expensive_trade(f):
    """A window over all the rows (an aggregate for the whole relation, as a scalar subquery would give) compared with each row."""
    trades = _trades(f)
    with_top = trades.extend(top=lambda r: r.price.max().over())
    return with_top.filter(lambda r: r.price == r.top).select("account", "sym", "price")


def _price_as_a_multiple(f):
    trades = _trades(f)
    doubled = trades.extend(double=lambda r: r.price * 2.0).select("sym", "double")
    return doubled.order_by(doubled["double"].descending()).limit(2)


def _totals_per_account(f):
    """The rows of a relation grouped by one of its columns, and an aggregate of each group."""
    totals = _trades(f).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum(), trades=lambda r: r.price.count())
    return totals.order_by(totals["account"].ascending())


def _accounts_with_a_large_total(f):
    totals = _trades(f).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum())
    large = totals.filter(lambda r: r.total > 400.0)
    return large.order_by(large["total"].descending())


def _totals_of_the_accounts_but_one(f):
    """A condition on a grouping column, which is a HAVING of the select that groups."""
    totals = _trades(f).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum())
    kept = totals.filter(lambda r: r.account != "Gamma Fund")
    return kept.order_by(kept["account"].ascending())


def _large_totals_of_the_accounts_but_one(f):
    """Two conditions of the groups, one on a grouping column and one on an aggregate, are one HAVING."""
    totals = _trades(f).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum())
    kept = totals.filter(lambda r: r.account != "Gamma Fund").filter(lambda r: r.total > 400.0)
    return kept.order_by(kept["account"].ascending())


def _accounts_read_through_their_typed_aggregates(f):
    """A query over a grouped result reads the aggregates by their types: the symbols joined into text, ``all`` and ``any`` of a
    condition (booleans), a count, a count of the different values, an average, a missing value filled in (the type of the text it is applied to)."""
    summary = _trades(f).group_by(lambda r: r.account).aggregate(
        symbols=lambda r: r.sym.join(",", order_by=[r.sym.ascending()]),
        all_dear=lambda r: (r.price > 250.0).all(),
        any_dear=lambda r: (r.price > 250.0).any(),
        trades=lambda r: r.price.count(),
        different_symbols=lambda r: r.sym.count_distinct(),
        average=lambda r: r.price.average())
    first_three = summary.order_by(summary["account"].ascending()).limit(3)  # a limit: the result is read as a relation of its own
    kept = first_three.filter(lambda r: r.symbols != "MSFT,TSLA").extend(shown=lambda r: r.symbols.fill_null("none"))
    chosen = kept.select("account", "shown", "all_dear", "any_dear", "trades", "different_symbols", "average")
    return chosen.order_by(chosen["account"].ascending())


def _account_totals(f):
    """One row for each account: ``total_account`` and ``total``."""
    return _trades(f).group_by(lambda r: r.account).aggregate(total=lambda r: r.price.sum()).extend(
        total_account=lambda r: r.account).select("total_account", "total")


def _dearer_trades(f, over: float = 350.0):
    """The trades over a price (350), as a relation of their own: ``dear_account``, ``dear_sym``."""
    dear = _trades(f).filter(lambda r: r.price > over)
    return dear.extend(dear_account=lambda r: r.account, dear_sym=lambda r: r.sym).select("dear_account", "dear_sym")


def _flagged_trades(f):
    """The trades over 350 are Beta's TSLA (400, not settled) and Gamma's GS (500, settled): each is a row of a relation with a boolean column,
    ``settled``, that a condition reads as it stands."""
    return f.find_all(None, _AT, [f.account().name().alias("flag_account"), f.symbol().alias("flag_sym"),
                                  f.price().alias("flag_price"), f.is_settled().alias("settled")])


def _accounts_with_a_settled_trade_over_350(f):
    """The boolean column is a side of an ``&`` in the condition of an EXISTS: Beta's trade over 350 is not settled, so only Gamma has one."""
    accounts = _account_totals(f).select("total_account")
    flagged = _flagged_trades(f)
    kept = accounts.filter(lambda r: exists(flagged, lambda s: (s.flag_account == r.total_account) & s.settled & (s.flag_price > 350.0)))
    return kept.order_by(kept["total_account"].ascending())


def _accounts_when_a_settled_trade_is_between_350_and_450(f):
    """The boolean column is the whole condition of an EXISTS: the one trade between 350 and 450 is Beta's TSLA, which is not settled, so no
    account is kept."""
    accounts = _account_totals(f).select("total_account")
    between = _flagged_trades(f).filter(lambda r: (r.flag_price > 350.0) & (r.flag_price < 450.0))
    kept = accounts.filter(lambda r: exists(between, lambda s: s.settled))
    return kept.order_by(kept["total_account"].ascending())


def _accounts_joined_to_the_settled_trades_over_350(f):
    """The boolean column is the whole condition of a join: it holds for Gamma's GS and not for Beta's TSLA, so each account is paired with GS."""
    accounts = _account_totals(f).select("total_account")
    over = _flagged_trades(f).filter(lambda r: r.flag_price > 350.0)
    joined = accounts.join(over, lambda a, t: t.settled, how="inner")
    result = joined.select("total_account", "flag_sym")
    return result.order_by(result["total_account"].ascending())


def _each_trade_labelled_by_a_bare_boolean(f):
    """The boolean column is the whole condition of a ``when``: every trade is settled but Beta's TSLA."""
    flagged = _flagged_trades(f).extend(label=lambda r: when(r.settled).then("settled").otherwise("open")).select("flag_sym", "flag_price", "label")
    return flagged.order_by(flagged["flag_price"].ascending())


def _each_account_labelled_by_an_exists(f):
    """An EXISTS is the condition of a ``when``: of the accounts, Beta and Gamma have a trade over 350 and Alpha has not."""
    accounts = _account_totals(f).select("total_account")
    dear = _dearer_trades(f)
    labelled = accounts.extend(has_a_dear_trade=lambda r: when(exists(dear, lambda t: t.dear_account == r.total_account)).then("yes").otherwise("no"))
    return labelled.order_by(labelled["total_account"].ascending())


def _each_trade_with_its_account_total(f):
    trades = _trades(f)
    joined = trades.join(_account_totals(f), lambda t, a: t.account == a.total_account, how="inner")
    result = joined.select("sym", "price", "total")
    return result.order_by(result["price"].ascending())


def _accounts_with_the_trades_over_350(f, how):
    accounts = _account_totals(f).select("total_account")
    joined = accounts.join(_dearer_trades(f), lambda a, t: a.total_account == t.dear_account, how=how)
    result = joined.select("total_account", "dear_sym")
    return result.order_by(result["total_account"].ascending())


def _accounts_that_have_a_trade_over_350(f, has):
    """EXISTS (or NOT EXISTS) a trade over 350 of the account: the other result's rows are tested, and none of its columns are shown."""
    accounts = _account_totals(f).select("total_account")
    dearer = _dearer_trades(f)
    kept = accounts.filter(lambda r: exists(dearer, lambda t: t.dear_account == r.total_account) if has
                           else ~exists(dearer, lambda t: t.dear_account == r.total_account))
    return kept.order_by(kept["total_account"].ascending())


def _accounts_with_a_trade_over_350_of_a_symbol_that_has_one_over_450(f):
    """An EXISTS inside the condition of an EXISTS: each reads a relation of its own, which is a query written with aliases of its own, so the
    numbers of the aliases show the order in which the relations are written."""
    accounts = _account_totals(f).select("total_account")
    dear, dearer = _dearer_trades(f), _dearer_trades(f, 450.0)
    kept = accounts.filter(lambda r: exists(dear, lambda t: (t.dear_account == r.total_account)
                                            & exists(dearer, lambda u: u.dear_sym == t.dear_sym)))
    return kept.order_by(kept["total_account"].ascending())


def _right_join_of_the_trades_over_350_to_the_accounts(f):
    """The accounts are the right side: every account is kept, with NULL where it has no trade over 350."""
    joined = _dearer_trades(f).join(_account_totals(f).select("total_account"),
                                    lambda t, a: t.dear_account == a.total_account, how="right")
    result = joined.select("total_account", "dear_sym")
    return result.order_by(result["total_account"].ascending())


def _full_join_of_two_accounts_to_the_trades_over_350(f):
    """Alpha and Beta, with the trades over 350 (Beta's and Gamma's): Alpha has none, and Gamma's is of an account not listed."""
    accounts = _account_totals(f).filter(lambda r: r.total_account != "Gamma Fund").select("total_account")
    joined = accounts.join(_dearer_trades(f), lambda a, t: a.total_account == t.dear_account, how="full")
    result = joined.select("total_account", "dear_sym")
    return result.order_by(result["total_account"].ascending(), result["dear_sym"].ascending())


def _dearer_trades_of_each_account_joined_again(f):
    """A join is a result, so it is joined again: the accounts left joined to the trades over 350 (Alpha has none), then inner joined to every trade of the
    account, and the rows that found a trade over 350 are kept: Beta's TSLA with each of Beta's two trades, and Gamma's GS with its one."""
    accounts = _account_totals(f).select("total_account")
    first = accounts.join(_dearer_trades(f), lambda a, t: a.total_account == t.dear_account, how="left")
    second = first.join(_flagged_trades(f), lambda r, t: r.total_account == t.flag_account, how="inner")
    kept = second.filter(lambda r: r.dear_sym.is_not_none()).select("total_account", "dear_sym", "flag_sym")
    return kept.order_by(kept["total_account"].ascending(), kept["flag_sym"].ascending())


def _accounts_paired_with_the_trade_of_their_total_by_a_compound_condition(f):
    """Alpha's total is 300 (its trades are 100 and 200), which is the price of Beta's MSFT; Gamma's total is 500, which is its own GS's price, and the
    second comparison of the condition leaves that pair out."""
    joined = _account_totals(f).join(_trades(f), lambda a, t: (a.total_account != t.account) & (a.total == t.price), how="inner")
    return joined.select("total_account", "sym")


def _accounts_with_a_trade_over_350_and_a_total_over_600(f):
    accounts = _account_totals(f).select("total_account", "total")
    dearer = _dearer_trades(f)
    kept = accounts.filter(lambda r: exists(dearer, lambda t: t.dear_account == r.total_account) & (r.total > 600.0))
    return kept.order_by(kept["total_account"].ascending())


def _alpha_or_the_accounts_with_a_trade_over_450(f):
    accounts = _account_totals(f).select("total_account")
    dearest = _dearer_trades(f, 450.0)
    kept = accounts.filter(lambda r: exists(dearest, lambda t: t.dear_account == r.total_account) | (r.total_account == "Alpha Fund"))
    return kept.order_by(kept["total_account"].ascending())


def _accounts_with_a_higher_total_than_another(f):
    """A result is tested against itself: the totals are 300 (Alpha), 700 (Beta) and 500 (Gamma), and Beta's is the one that none is higher than."""
    accounts = _account_totals(f)
    kept = accounts.filter(lambda r: exists(accounts, lambda s: s.total > r.total)).select("total_account", "total")
    return kept.order_by(kept["total_account"].ascending())


def _totals_by_account_and_whether_settled(f):
    totals = _flagged_trades(f).group_by(lambda r: [r.flag_account, r.settled]).aggregate(total=lambda r: r.flag_price.sum())
    return totals.order_by(totals["flag_account"].ascending(), totals["settled"].ascending())


def _trades_between_150_and_450_by_two_conditions_of_one_filter(f):
    """Two conditions given to one ``filter`` are both required: GOOG (200), MSFT (300) and TSLA (400) are over 150 and under 450."""
    kept = _trades(f).filter(lambda r: r.price > 150.0, lambda r: r.price < 450.0)
    return kept.order_by(kept["price"].ascending())


def _totals_by_the_length_of_the_symbol(f):
    """A group key that is an expression with a name of its own: AAPL, GOOG, MSFT and TSLA are 4 long (100 + 200 + 300 + 400) and GS is 2 (500)."""
    totals = _trades(f).group_by(lambda r: r.sym.length().alias("size")).aggregate(n=lambda r: r.price.count(), total=lambda r: r.price.sum())
    return totals.order_by(totals["size"].ascending())


def _accounts_paired_with_the_trades_by_and_or_or(f):
    """``((account is the trade's and the total is not its price) or the price is over 450)``: each account has its trades but for Gamma's GS (its total
    is its price), and every account is paired with GS, the one price over 450."""
    joined = _account_totals(f).join(
        _trades(f), lambda a, t: ((a.total_account == t.account) & (a.total != t.price)) | (t.price > 450.0), how="inner")
    result = joined.select("total_account", "sym")
    return result.order_by(result["total_account"].ascending(), result["sym"].ascending())


def _accounts_with_a_trade_over_350_and_none_over_450(f):
    accounts = _account_totals(f).select("total_account")
    dear, dearest = _dearer_trades(f), _dearer_trades(f, 450.0)
    kept = accounts.filter(lambda r: exists(dear, lambda t: t.dear_account == r.total_account)
                           & ~exists(dearest, lambda t: t.dear_account == r.total_account))
    return kept.order_by(kept["total_account"].ascending())


def _totals_of_the_trades_over_150_of_each_account_total(f):
    """A join, filtered, grouped and ordered like any result: the trades over 150 are GOOG (Alpha, 200), MSFT and TSLA (Beta, 300 and 400) and GS (Gamma, 500)."""
    joined = _trades(f).join(_account_totals(f), lambda t, a: t.account == a.total_account, how="inner")
    totals = joined.filter(lambda r: r.price > 150.0).group_by(lambda r: r.total_account).aggregate(n=lambda r: r.price.count(), spent=lambda r: r.price.sum())
    return totals.order_by(totals["spent"].descending())


def _percentile_of_each_account(name: str, column: Callable) -> TestExpectation:
    """The percentile of the prices of each account (the CSV has numpy's quantile of the prices of an account)."""
    return TestExpectation(
        name=name,
        query=lambda f: f.find_all(None, _AT, [f.account().name(), column(f)]).group_by(f.account().name()).order_by(f.account().name().ascending()),
    )


_PERCENTILE_EXPECTATIONS = [
    _percentile_of_each_account("median_price_per_account", lambda f: f.price().percentile(0.5)),
    _percentile_of_each_account("percentile_price_interpolates_between_the_values", lambda f: f.price().percentile(0.25)),
    _percentile_of_each_account("discrete_percentile_price_is_a_value_that_is_there", lambda f: f.price().percentile(0.5, continuous=False)),
    _percentile_of_each_account("percentile_price_from_the_largest_value", lambda f: f.price().percentile(0.25, ascending=False)),
    _percentile_of_each_account("quantile_price_is_the_percentile_as_numpy_names_it", lambda f: f.price().quantile(0.9)),
    _percentile_of_each_account("quantile_price_by_inverted_cdf_is_a_value_that_is_there", lambda f: f.price().quantile(0.9, method="inverted_cdf")),
    _percentile_of_each_account("percentile_of_an_expression", lambda f: (f.price() * 2).percentile(0.5)),
    TestExpectation(
        name="median_price_of_all_the_trades",
        query=lambda f: f.find_all(None, _AT, [f.price().percentile(0.5).alias("median"), f.price().percentile(0.9, continuous=False).alias("p90")]),
    ),
]

TRADE_GROUP_BY_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        *_PERCENTILE_EXPECTATIONS,
        TestExpectation(
            name="average_price_per_account",
            query=lambda f: f.find_all(
                None, _AT,
                [f.account().name(), f.price().average()],
            ).group_by(f.account().name()).order_by(f.account().name().ascending()),
        ),
        # With no group_by, the columns that are not aggregated are what the aggregates are grouped by.
        TestExpectation(
            name="average_price_per_account_grouped_by_the_plain_columns",
            query=lambda f: f.find_all(
                None, _AT,
                [f.account().name(), f.price().average()],
            ).order_by(f.account().name().ascending()),
        ),
        TestExpectation(
            name="average_price_settled_only",
            query=lambda f: f.find_all(
                None, _AT,
                [f.account().name(), f.price().average()],
                f.is_settled().is_true(),
            ).group_by(f.account().name()).order_by(f.account().name().ascending()),
        ),
        TestExpectation(
            name="group_count_per_account",
            query=lambda f: f.find_all(
                None, _AT, [f.account().name(), f.count()],
            ).group_by(f.account().name()).order_by(f.account().name().ascending()),
        ),
        # --- each step is a relation: filter, extend and select take the result before them and return one ---
        TestExpectation(
            name="chain_filter_on_a_column",
            query=_expensive_trades,
        ),
        TestExpectation(
            name="chain_filter_on_a_boolean_column",
            query=_expensive_trades_by_a_boolean_column,
        ),
        TestExpectation(
            name="chain_window_then_filter_on_it",
            query=_top_trade_per_account,
        ),
        TestExpectation(
            name="chain_window_over_all_rows",
            query=_most_expensive_trade,
        ),
        TestExpectation(
            name="chain_extend_an_expression_and_select",
            query=_price_as_a_multiple,
        ),
        TestExpectation(
            name="chain_group_by_a_column_and_aggregate",
            query=_totals_per_account,
        ),
        TestExpectation(
            name="chain_reads_joined_text_and_boolean_aggregates_by_their_types",
            query=_accounts_read_through_their_typed_aggregates,
        ),
        TestExpectation(
            name="chain_filter_the_groups",
            query=_accounts_with_a_large_total,
        ),
        TestExpectation(
            name="chain_filter_the_groups_on_a_grouping_column",
            query=_totals_of_the_accounts_but_one,
        ),
        TestExpectation(
            name="chain_filter_the_groups_on_a_grouping_column_and_a_total",
            query=_large_totals_of_the_accounts_but_one,
        ),
        TestExpectation(
            # the same pattern on an optional property (the branch of an account is 0..1) as in a WHERE, which is guarded with IS NOT NULL, is not in a HAVING: it is as written
            name="having_a_pattern_on_an_optional_property_is_not_guarded",
            query=lambda f: f.find_all(None, _AT, [f.account().branch().city(), f.price().sum().alias("total")])
            .group_by(f.account().branch().city()).having(f.account().branch().city().starts_with("Lon")),
        ),
        TestExpectation(
            name="chain_aggregate_the_whole_relation",
            query=lambda f: _trades(f).aggregate(total=lambda r: r.price.sum(), highest=lambda r: r.price.max(),
                                                 average_of_five=lambda r: r.price.sum() / 5.0),
        ),
        TestExpectation(
            name="join_inner_on_a_column_of_each",
            query=_each_trade_with_its_account_total,
        ),
        TestExpectation(
            name="join_left_keeps_the_rows_that_find_no_match",
            query=lambda f: _accounts_with_the_trades_over_350(f, "left"),
        ),
        TestExpectation(
            name="exists_keeps_the_rows_that_have_a_match",
            query=lambda f: _accounts_that_have_a_trade_over_350(f, True),
        ),
        # The trades over 350 are Beta's TSLA (400) and Gamma's GS (500), and the one trade over 450 is GS: the account whose trade over 350 is of a
        # symbol that has one over 450 is Gamma's.
        TestExpectation(
            name="exists_in_the_condition_of_an_exists",
            query=_accounts_with_a_trade_over_350_of_a_symbol_that_has_one_over_450,
        ),
        TestExpectation(
            name="join_of_a_join_then_a_filter_on_the_right_side",
            query=_dearer_trades_of_each_account_joined_again,
        ),
        TestExpectation(
            name="join_on_two_comparisons_one_of_them_not_equal",
            query=_accounts_paired_with_the_trade_of_their_total_by_a_compound_condition,
        ),
        TestExpectation(
            name="exists_and_a_condition_on_the_row",
            query=_accounts_with_a_trade_over_350_and_a_total_over_600,
        ),
        TestExpectation(
            name="exists_or_a_condition_on_the_row",
            query=_alpha_or_the_accounts_with_a_trade_over_450,
        ),
        TestExpectation(
            name="exists_of_a_result_against_itself",
            query=_accounts_with_a_higher_total_than_another,
        ),
        TestExpectation(
            name="chain_group_by_two_columns_in_one_step",
            query=_totals_by_account_and_whether_settled,
        ),
        TestExpectation(
            name="a_column_beside_an_aggregate_of_aggregates_is_grouped",
            query=lambda f: f.find_all(None, _AT, [f.account().name(), f.price().sum() / f.price().count()]).order_by(f.account().name().ascending()),
        ),
        TestExpectation(name="chain_filter_with_two_conditions", query=_trades_between_150_and_450_by_two_conditions_of_one_filter),
        TestExpectation(name="chain_group_by_an_expression_with_a_name", query=_totals_by_the_length_of_the_symbol),
        TestExpectation(name="join_on_comparisons_combined_with_and_and_or", query=_accounts_paired_with_the_trades_by_and_or_or),
        TestExpectation(name="exists_and_not_exists_of_the_same_row", query=_accounts_with_a_trade_over_350_and_none_over_450),
        TestExpectation(name="a_join_then_filter_group_and_order", query=_totals_of_the_trades_over_150_of_each_account_total),
        TestExpectation(
            name="exists_with_a_bare_boolean_in_its_condition",
            query=_accounts_with_a_settled_trade_over_350,
        ),
        TestExpectation(
            name="exists_of_a_bare_boolean_that_no_row_has",
            query=_accounts_when_a_settled_trade_is_between_350_and_450,
        ),
        TestExpectation(
            name="join_on_a_bare_boolean",
            query=_accounts_joined_to_the_settled_trades_over_350,
        ),
        TestExpectation(
            name="when_of_a_bare_boolean",
            query=_each_trade_labelled_by_a_bare_boolean,
        ),
        TestExpectation(
            name="when_of_an_exists",
            query=_each_account_labelled_by_an_exists,
        ),
        TestExpectation(
            name="not_exists_keeps_the_rows_that_have_none",
            query=lambda f: _accounts_that_have_a_trade_over_350(f, False),
        ),
        TestExpectation(
            name="join_right_keeps_every_row_of_the_right",
            query=_right_join_of_the_trades_over_350_to_the_accounts,
        ),
        TestExpectation(
            name="join_full_keeps_the_rows_of_both_that_find_no_match",
            # the row with no account is first: a missing value is the smallest, so it comes first when ascending
            query=_full_join_of_two_accounts_to_the_trades_over_350,
        ),
    ],
)


# Windows over the trades of that dataset: Alpha Fund has AAPL (100) and GOOG (200), Beta Fund MSFT (300) and TSLA (400, not settled), Gamma Fund GS (500) alone.
TRADE_GROUP_BY_WINDOW_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        TestExpectation(
            name="a_running_sum_in_each_account_ordered_by_price",
            query=lambda f: f.find_all(None, _AT, [
                f.symbol(), f.price().sum().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("running"),
            ]).order_by(f.price().ascending()),
        ),
        TestExpectation(
            name="a_running_sum_in_each_account_ordered_by_price_descending",
            query=lambda f: f.find_all(None, _AT, [
                f.symbol(), f.price().sum().over(partition_by=[f.account().name()], order_by=[f.price().descending()]).alias("running"),
            ]).order_by(f.price().ascending()),
        ),
        TestExpectation(
            name="a_running_average_minimum_maximum_and_count_in_each_account",
            query=lambda f: f.find_all(None, _AT, [
                f.symbol(),
                f.price().average().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("average"),
                f.price().min().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("smallest"),
                f.price().max().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("largest"),
                f.price().count().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("trades"),
            ]).order_by(f.price().ascending()),
        ),
        # rows that tie in the ordering are peers: each sees the whole of its tie, as SQL's default frame (RANGE) has it
        TestExpectation(
            name="rows_that_tie_in_the_ordering_have_the_same_running_sum",
            query=lambda f: f.find_all(None, _AT, [
                f.symbol(), f.price().sum().over(order_by=[f.account().name().ascending()]).alias("running"),
            ]).order_by(f.price().ascending()),
        ),
        # a boolean aggregate is all() or any() of a boolean: whether every trade so far (by price) of the account is settled, and whether any is dearer than 350, from the dearest
        TestExpectation(
            name="a_running_all_and_any_of_booleans_in_each_account",
            query=lambda f: f.find_all(None, _AT, [
                f.symbol(),
                f.is_settled().is_true().all().over(partition_by=[f.account().name()], order_by=[f.price().ascending()]).alias("all_settled"),
                (f.price() > 350.0).any().over(partition_by=[f.account().name()], order_by=[f.price().descending()]).alias("any_dear"),
            ]).order_by(f.price().ascending()),
        ),
    ],
)


def _by_account(name: str, column: Callable) -> TestExpectation:
    """An aggregate of each account's trades (Alpha has two, 100 and 200; Beta two, 300 and 400; Gamma one, 500)."""
    return TestExpectation(
        name=name,
        query=lambda f: f.find_all(None, _AT, [f.account().name(), column(f)]).group_by(f.account().name()).order_by(f.account().name().ascending()),
    )


# The aggregates that every expression has (count, min, std, var, quantile, percentile), on an expression and not a column: twice the price, the price plus one, the
# length of the symbol and a conditional with missing values. Gamma has a single trade, so its sample deviation and variance are missing; a conditional that is missing
# for every trade of Alpha gives it no value to count, take the smallest of, or deviate.
TRADE_GROUP_BY_EXPRESSION_AGGREGATE_FINDER_SPECS = FinderSpec(
    finder_name="TradeFinder",
    mapping_file=FINANCE_MAPPING,
    expectations=[
        _by_account("count_of_an_expression", lambda f: (f.price() * 2).count()),
        _by_account("min_of_an_expression", lambda f: (f.price() + 1).min()),
        _by_account("sample_std_of_an_expression_is_missing_for_a_group_of_one", lambda f: (f.price() * 2).std()),
        _by_account("population_std_of_an_expression_is_zero_for_a_group_of_one", lambda f: (f.price() * 2).std(ddof=0)),
        _by_account("sample_var_of_an_expression_is_missing_for_a_group_of_one", lambda f: (f.price() * 2).var()),
        _by_account("population_var_of_an_expression_is_zero_for_a_group_of_one", lambda f: (f.price() * 2).var(ddof=0)),
        _by_account("quantile_of_an_expression_interpolates", lambda f: (f.price() * 2).quantile(0.25)),
        _by_account("quantile_of_an_expression_by_inverted_cdf_is_a_value_that_is_there", lambda f: (f.price() * 2).quantile(0.25, method="inverted_cdf")),
        _by_account("percentile_of_an_expression_from_the_largest_value", lambda f: (f.price() * 2).percentile(0.25, ascending=False)),
        _by_account("min_of_the_length_of_a_symbol", lambda f: f.symbol().length().min()),
        _by_account("std_of_the_length_of_a_symbol", lambda f: f.symbol().length().std()),
        _by_account("count_of_a_conditional_counts_the_values_that_are_there", lambda f: when(f.price() > 250.0).then(f.price()).count()),
        _by_account("min_of_a_conditional_is_missing_for_a_group_of_no_values", lambda f: when(f.price() > 250.0).then(f.price()).min()),
        _by_account("std_of_a_conditional_is_missing_for_a_group_of_fewer_than_two_values", lambda f: when(f.price() > 250.0).then(f.price()).std()),
        TestExpectation(
            name="statistics_of_an_expression_over_every_trade",
            query=lambda f: f.find_all(None, _AT, [
                (f.price() * 2).count().alias("n"), (f.price() * 2).min().alias("smallest"), (f.price() * 2).std().alias("std"),
                (f.price() * 2).var().alias("var"), (f.price() * 2).quantile(0.25).alias("q25")]),
        ),
    ],
)
