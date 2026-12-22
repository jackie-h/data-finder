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
        LegendHarness.assertRows("finance/expected/trade/aapl_with_account.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~['Account Name': x|$x.account.name, Symbol: x|$x.symbol, Price: x|$x.price])\n}\n", "finance/trade/aapl_with_account"), false, false);
    }

    @Test
    public void t_both_trades_active_in_2021() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/both_trades_active_in_2021.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade/both_trades_active_in_2021"), true, false);
    }

    @Test
    public void t_filter_by_is_settled_bare() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_is_settled_bare.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|$x.isSettled)->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_is_settled_bare"), false, false);
    }

    @Test
    public void t_filter_by_is_settled_true() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_is_settled_true.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.isSettled == true))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_is_settled_true"), false, false);
    }

    @Test
    public void t_filter_by_not_is_settled() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_not_is_settled.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|!($x.isSettled))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_not_is_settled"), false, false);
    }

    @Test
    public void t_filter_by_not_of_a_settled_trade_under_100() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_by_not_of_a_settled_trade_under_100.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|!(($x.isSettled && ($x.price < 100.0))))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_by_not_of_a_settled_trade_under_100"), false, false);
    }

    @Test
    public void t_filter_on_a_difference() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_on_a_difference.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|(dateDiff($x.validFrom, %2020-02-01T00:00:00, DurationUnit.DAYS) >= 31))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_on_a_difference"), false, false);
    }

    @Test
    public void t_filter_on_a_month_in_a_list() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_on_a_month_in_a_list.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|$x.validFrom->monthNumber()->in([1, 2]))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_on_a_month_in_a_list"), false, false);
    }

    @Test
    public void t_filter_on_a_moved_datetime() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_on_a_moved_datetime.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.validFrom->adjust(1, DurationUnit.DAYS) > %2020-01-01T00:00:00))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_on_a_moved_datetime"), false, false);
    }

    @Test
    public void t_filter_on_a_year() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_on_a_year.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.validFrom->year() == 2020))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_on_a_year"), false, false);
    }

    @Test
    public void t_filter_on_the_first_day_of_the_month() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/filter_on_the_first_day_of_the_month.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.validFrom->firstDayOfMonth() == %2020-01-01))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/filter_on_the_first_day_of_the_month"), false, false);
    }

    @Test
    public void t_goog_expired() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/goog_expired.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/goog_expired"), false, false);
    }

    @Test
    public void t_interval_against_a_datetime() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/interval_against_a_datetime.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[_0: x|($x.validTo - %2021-01-01T00:00:00)])->aggregate(~[longest: x|$x._0 : y|$y->max()])\n}\n", "finance/trade/interval_against_a_datetime"), false, false);
    }

    @Test
    public void t_interval_between_two_datetimes() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/interval_between_two_datetimes.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol, length: x|($x.validTo - $x.validFrom)])\n}\n", "finance/trade/interval_between_two_datetimes"), false, false);
    }

    @Test
    public void t_interval_compared_with_a_timedelta() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/interval_compared_with_a_timedelta.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|(dateDiff($x.validFrom, $x.validTo, DurationUnit.MICROSECONDS) > 63158400000000))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/interval_compared_with_a_timedelta"), false, false);
    }

    @Test
    public void t_interval_compared_with_a_timedelta_that_none_exceeds() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/interval_compared_with_a_timedelta_that_none_exceeds.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|(dateDiff($x.validFrom, $x.validTo, DurationUnit.MICROSECONDS) < 63158400000000))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/interval_compared_with_a_timedelta_that_none_exceeds"), false, false);
    }

    @Test
    public void t_interval_smallest() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/interval_smallest.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[_0: x|($x.validTo - $x.validFrom)])->aggregate(~[shortest: x|$x._0 : y|$y->min()])\n}\n", "finance/trade/interval_smallest"), false, false);
    }

    @Test
    public void t_is_settled_eq_operator() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/is_settled_eq_operator.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.isSettled == true))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/is_settled_eq_operator"), false, false);
    }

    @Test
    public void t_is_settled_is_false() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/is_settled_is_false.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.isSettled == false))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/is_settled_is_false"), false, false);
    }

    @Test
    public void t_is_settled_is_true() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/is_settled_is_true.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.isSettled == true))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/is_settled_is_true"), false, false);
    }

    @Test
    public void t_price_sum_single_active_trade() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/price_sum_single_active_trade.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~[_0: x|$x.price])->aggregate(~['Sum Price': x|$x._0 : y|$y->sum()])\n}\n", "finance/trade/price_sum_single_active_trade"), false, false);
    }

    @Test
    public void t_valid_from_add_days() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_days.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Days Valid From': x|$x.validFrom->adjust(1, DurationUnit.DAYS)])\n}\n", "finance/trade/valid_from_add_days"), false, false);
    }

    @Test
    public void t_valid_from_add_hours() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_hours.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Hours Valid From': x|$x.validFrom->adjust(2, DurationUnit.HOURS)])\n}\n", "finance/trade/valid_from_add_hours"), false, false);
    }

    @Test
    public void t_valid_from_add_minutes() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_minutes.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Minutes Valid From': x|$x.validFrom->adjust(30, DurationUnit.MINUTES)])\n}\n", "finance/trade/valid_from_add_minutes"), false, false);
    }

    @Test
    public void t_valid_from_add_months() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_months.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Months Valid From': x|$x.validFrom->adjust(2, DurationUnit.MONTHS)])\n}\n", "finance/trade/valid_from_add_months"), false, false);
    }

    @Test
    public void t_valid_from_add_seconds() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_seconds.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Seconds Valid From': x|$x.validFrom->adjust(60, DurationUnit.SECONDS)])\n}\n", "finance/trade/valid_from_add_seconds"), false, false);
    }

    @Test
    public void t_valid_from_add_timedelta() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_timedelta.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Hours Valid From': x|$x.validFrom->adjust(7200000000, DurationUnit.MICROSECONDS)])\n}\n", "finance/trade/valid_from_add_timedelta"), false, false);
    }

    @Test
    public void t_valid_from_add_timedelta_days() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_timedelta_days.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Days Valid From': x|$x.validFrom->adjust(86400000000, DurationUnit.MICROSECONDS)])\n}\n", "finance/trade/valid_from_add_timedelta_days"), false, false);
    }

    @Test
    public void t_valid_from_add_timedelta_minutes() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_timedelta_minutes.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Minutes Valid From': x|$x.validFrom->adjust(1800000000, DurationUnit.MICROSECONDS)])\n}\n", "finance/trade/valid_from_add_timedelta_minutes"), false, false);
    }

    @Test
    public void t_valid_from_add_timedelta_seconds() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_timedelta_seconds.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Seconds Valid From': x|$x.validFrom->adjust(30000000, DurationUnit.MICROSECONDS)])\n}\n", "finance/trade/valid_from_add_timedelta_seconds"), false, false);
    }

    @Test
    public void t_valid_from_add_years() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_add_years.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Add Years Valid From': x|$x.validFrom->adjust(1, DurationUnit.YEARS)])\n}\n", "finance/trade/valid_from_add_years"), false, false);
    }

    @Test
    public void t_valid_from_day() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_day.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Day Valid From': x|$x.validFrom->dayOfMonth()])\n}\n", "finance/trade/valid_from_day"), false, false);
    }

    @Test
    public void t_valid_from_day_of_week() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_day_of_week.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Day Of Week Valid From': x|$x.validFrom->dayOfWeekNumber()])\n}\n", "finance/trade/valid_from_day_of_week"), false, false);
    }

    @Test
    public void t_valid_from_diff_days() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_diff_days.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Diff Days Valid From': x|dateDiff($x.validFrom, %2020-02-01T00:00:00, DurationUnit.DAYS)])\n}\n", "finance/trade/valid_from_diff_days"), false, false);
    }

    @Test
    public void t_valid_from_diff_hours() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_diff_hours.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Diff Hours Valid From': x|dateDiff($x.validFrom, %2020-01-02T00:00:00, DurationUnit.HOURS)])\n}\n", "finance/trade/valid_from_diff_hours"), false, false);
    }

    @Test
    public void t_valid_from_diff_minutes() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_diff_minutes.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Diff Minutes Valid From': x|dateDiff($x.validFrom, %2020-01-01T02:00:00, DurationUnit.MINUTES)])\n}\n", "finance/trade/valid_from_diff_minutes"), false, false);
    }

    @Test
    public void t_valid_from_diff_months() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_diff_months.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Diff Months Valid From': x|dateDiff($x.validFrom, %2020-04-01T00:00:00, DurationUnit.MONTHS)])\n}\n", "finance/trade/valid_from_diff_months"), false, false);
    }

    @Test
    public void t_valid_from_diff_seconds() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_diff_seconds.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Diff Seconds Valid From': x|dateDiff($x.validFrom, %2020-01-01T00:01:00, DurationUnit.SECONDS)])\n}\n", "finance/trade/valid_from_diff_seconds"), false, false);
    }

    @Test
    public void t_valid_from_diff_years() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_diff_years.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Diff Years Valid From': x|dateDiff($x.validFrom, %2022-01-01T00:00:00, DurationUnit.YEARS)])\n}\n", "finance/trade/valid_from_diff_years"), false, false);
    }

    @Test
    public void t_valid_from_eq_operator() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_eq_operator.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.validFrom == %2020-01-01T00:00:00))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/valid_from_eq_operator"), false, false);
    }

    @Test
    public void t_valid_from_hour() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_hour.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Hour Valid From': x|$x.validFrom->hour()])\n}\n", "finance/trade/valid_from_hour"), false, false);
    }

    @Test
    public void t_valid_from_minute() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_minute.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Minute Valid From': x|$x.validFrom->minute()])\n}\n", "finance/trade/valid_from_minute"), false, false);
    }

    @Test
    public void t_valid_from_month() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_month.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Month Valid From': x|$x.validFrom->monthNumber()])\n}\n", "finance/trade/valid_from_month"), false, false);
    }

    @Test
    public void t_valid_from_quarter() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_quarter.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Quarter Valid From': x|$x.validFrom->quarter()])\n}\n", "finance/trade/valid_from_quarter"), false, false);
    }

    @Test
    public void t_valid_from_second() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_second.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Second Valid From': x|$x.validFrom->second()])\n}\n", "finance/trade/valid_from_second"), false, false);
    }

    @Test
    public void t_valid_from_sub_timedelta() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_sub_timedelta.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Hours Valid From': x|$x.validFrom->adjust((-3600000000), DurationUnit.MICROSECONDS)])\n}\n", "finance/trade/valid_from_sub_timedelta"), false, false);
    }

    @Test
    public void t_valid_from_subtract_days() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_subtract_days.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Days Valid From': x|$x.validFrom->adjust(-1, DurationUnit.DAYS)])\n}\n", "finance/trade/valid_from_subtract_days"), false, false);
    }

    @Test
    public void t_valid_from_subtract_hours() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_subtract_hours.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Hours Valid From': x|$x.validFrom->adjust(-1, DurationUnit.HOURS)])\n}\n", "finance/trade/valid_from_subtract_hours"), false, false);
    }

    @Test
    public void t_valid_from_subtract_minutes() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_subtract_minutes.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Minutes Valid From': x|$x.validFrom->adjust(-5, DurationUnit.MINUTES)])\n}\n", "finance/trade/valid_from_subtract_minutes"), false, false);
    }

    @Test
    public void t_valid_from_subtract_months() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_subtract_months.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Months Valid From': x|$x.validFrom->adjust(-1, DurationUnit.MONTHS)])\n}\n", "finance/trade/valid_from_subtract_months"), false, false);
    }

    @Test
    public void t_valid_from_subtract_seconds() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_subtract_seconds.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Seconds Valid From': x|$x.validFrom->adjust(-30, DurationUnit.SECONDS)])\n}\n", "finance/trade/valid_from_subtract_seconds"), false, false);
    }

    @Test
    public void t_valid_from_subtract_years() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_subtract_years.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Subtract Years Valid From': x|$x.validFrom->adjust(-1, DurationUnit.YEARS)])\n}\n", "finance/trade/valid_from_subtract_years"), false, false);
    }

    @Test
    public void t_valid_from_week() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_week.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Week Of Year Valid From': x|$x.validFrom->weekOfYear()])\n}\n", "finance/trade/valid_from_week"), false, false);
    }

    @Test
    public void t_valid_from_year() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_from_year.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~['Year Valid From': x|$x.validFrom->year()])\n}\n", "finance/trade/valid_from_year"), false, false);
    }

    @Test
    public void t_valid_to_eq() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_to_eq.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.validTo == %2022-01-01T00:00:00))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/valid_to_eq"), false, false);
    }

    @Test
    public void t_valid_to_ge() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_to_ge.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.validTo >= %2022-01-01T00:00:00))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade/valid_to_ge"), true, false);
    }

    @Test
    public void t_valid_to_gt() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_to_gt.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.validTo > %2022-06-01T00:00:00))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/valid_to_gt"), false, false);
    }

    @Test
    public void t_valid_to_le() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_to_le.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.validTo <= %2022-01-01T00:00:00))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/valid_to_le"), false, false);
    }

    @Test
    public void t_valid_to_lt() throws Exception {
        LegendHarness.assertRows("finance/expected/trade/valid_to_lt.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.validTo < %2022-06-01T00:00:00))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade/valid_to_lt"), false, false);
    }
}
