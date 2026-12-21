package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade: do not edit.
public class FinanceTradeTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_aapl_with_account() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/aapl_with_account.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~['Account Name': x|$x.account.name, Symbol: x|$x.symbol, Price: x|$x.price])\n}\n", "finance/trade/aapl_with_account"), false);
    }

    @Test
    public void t_both_trades_active_in_2021() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/both_trades_active_in_2021.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade/both_trades_active_in_2021"), true);
    }

    @Test
    public void t_filter_by_is_settled_bare() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_is_settled_bare.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|$x.isSettled)->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_is_settled_bare"), false);
    }

    @Test
    public void t_filter_by_is_settled_true() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_is_settled_true.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.isSettled == true))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_is_settled_true"), false);
    }

    @Test
    public void t_filter_by_not_is_settled() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_not_is_settled.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|!($x.isSettled))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_not_is_settled"), false);
    }

    @Test
    public void t_filter_by_not_of_a_settled_trade_under_100() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_not_of_a_settled_trade_under_100.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|!(($x.isSettled && ($x.price < 100.0))))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_not_of_a_settled_trade_under_100"), false);
    }

    @Test
    @Ignore("the finder method valid_from")
    public void t_filter_on_a_difference() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_filter_on_a_month_in_a_list() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_filter_on_a_moved_datetime() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_filter_on_a_year() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_filter_on_the_first_day_of_the_month() {}

    @Test
    public void t_goog_expired() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/goog_expired.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/goog_expired"), false);
    }

    @Test
    @Ignore("the finder method valid_to")
    public void t_interval_against_a_datetime() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_interval_between_two_datetimes() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_interval_compared_with_a_timedelta() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_interval_compared_with_a_timedelta_that_none_exceeds() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_interval_smallest() {}

    @Test
    public void t_is_settled_eq_operator() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/is_settled_eq_operator.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.isSettled == true))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/is_settled_eq_operator"), false);
    }

    @Test
    @Ignore("the column function is_false")
    public void t_is_settled_is_false() {}

    @Test
    @Ignore("the column function is_true")
    public void t_is_settled_is_true() {}

    @Test
    public void t_price_sum_single_active_trade() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/price_sum_single_active_trade.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~[_0: x|$x.price])->aggregate(~['Sum Price': x|$x._0 : y|$y->sum()])\n}\n", "finance/trade/price_sum_single_active_trade"), false);
    }

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_days() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_hours() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_minutes() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_months() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_seconds() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_timedelta() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_timedelta_days() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_timedelta_minutes() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_timedelta_seconds() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_add_years() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_day() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_day_of_week() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_diff_days() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_diff_hours() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_diff_minutes() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_diff_months() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_diff_seconds() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_diff_years() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_eq_operator() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_hour() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_minute() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_month() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_quarter() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_second() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_sub_timedelta() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_subtract_days() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_subtract_hours() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_subtract_minutes() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_subtract_months() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_subtract_seconds() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_subtract_years() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_week() {}

    @Test
    @Ignore("the finder method valid_from")
    public void t_valid_from_year() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_valid_to_eq() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_valid_to_ge() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_valid_to_gt() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_valid_to_le() {}

    @Test
    @Ignore("the finder method valid_to")
    public void t_valid_to_lt() {}
}
