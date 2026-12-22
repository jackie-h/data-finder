package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance_group_by/trade_group_by_window: do not edit.
public class FinanceGroupByTradeGroupByWindowTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance_group_by");
    }

    @Test
    public void t_a_running_all_and_any_of_booleans_in_each_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_window/a_running_all_and_any_of_booleans_in_each_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[Symbol: x|$x.symbol])->extend(over(~['Account Name'], [ascending(~Price)]), ~all_settled: {p, w, r|$r.'All Expression'} : y|$y->forAll(v|$v))->extend(over(~['Account Name'], [descending(~Price)]), ~any_dear: {p, w, r|$r.'Any Expression'} : y|$y->exists(v|$v))->sort([ascending(~Price)])\n}\n", "finance_group_by/trade_group_by_window/a_running_all_and_any_of_booleans_in_each_account"), true, false);
    }

    @Test
    public void t_a_running_average_minimum_maximum_and_count_in_each_account() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_window/a_running_average_minimum_maximum_and_count_in_each_account.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[Symbol: x|$x.symbol])->extend(over(~['Account Name'], [ascending(~Price)]), ~average: {p, w, r|$r.'Average Price'} : y|$y->average())->extend(over(~['Account Name'], [ascending(~Price)]), ~smallest: {p, w, r|$r.'Min Price'} : y|$y->min())->extend(over(~['Account Name'], [ascending(~Price)]), ~largest: {p, w, r|$r.'Max Price'} : y|$y->max())->extend(over(~['Account Name'], [ascending(~Price)]), ~trades: {p, w, r|$r.'Count Price'} : y|$y->count())->sort([ascending(~Price)])\n}\n", "finance_group_by/trade_group_by_window/a_running_average_minimum_maximum_and_count_in_each_account"), true, false);
    }

    @Test
    public void t_a_running_sum_in_each_account_ordered_by_price() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[Symbol: x|$x.symbol])->extend(over(~['Account Name'], [ascending(~Price)]), ~running: {p, w, r|$r.'Sum Price'} : y|$y->sum())->sort([ascending(~Price)])\n}\n", "finance_group_by/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price"), true, false);
    }

    @Test
    public void t_a_running_sum_in_each_account_ordered_by_price_descending() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price_descending.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[Symbol: x|$x.symbol])->extend(over(~['Account Name'], [descending(~Price)]), ~running: {p, w, r|$r.'Sum Price'} : y|$y->sum())->sort([ascending(~Price)])\n}\n", "finance_group_by/trade_group_by_window/a_running_sum_in_each_account_ordered_by_price_descending"), true, false);
    }

    @Test
    public void t_rows_that_tie_in_the_ordering_have_the_same_running_sum() throws Exception {
        LegendHarness.assertRows("finance_group_by/expected/trade_group_by_window/rows_that_tie_in_the_ordering_have_the_same_running_sum.csv", LegendHarness.run("finance_group_by/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2030-01-01T00:00:00)->project(~[Symbol: x|$x.symbol])->extend(over([ascending(~'Account Name')]), ~running: {p, w, r|$r.'Sum Price'} : y|$y->sum())->sort([ascending(~Price)])\n}\n", "finance_group_by/trade_group_by_window/rows_that_tie_in_the_ordering_have_the_same_running_sum"), true, false);
    }
}
