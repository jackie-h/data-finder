package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_multi_hop: do not edit.
public class FinanceTradeMultiHopTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_filter_on_a_milestoned_navigation_applies_at_the_query_time() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/a_filter_on_a_milestoned_navigation_applies_at_the_query_time.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account->filter(each|($each.name == 'Acme Ltd')).branch.city])\n}\n", "finance/trade_multi_hop/a_filter_on_a_milestoned_navigation_applies_at_the_query_time"), false, false);
    }

    @Test
    public void t_a_filter_on_a_milestoned_navigation_that_no_live_version_holds_leaves_nothing_below_it() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/a_filter_on_a_milestoned_navigation_that_no_live_version_holds_leaves_nothing_below_it.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account->filter(each|($each.name == 'Acme Ltd')).branch.city])\n}\n", "finance/trade_multi_hop/a_filter_on_a_milestoned_navigation_that_no_live_version_holds_leaves_nothing_below_it"), false, false);
    }

    @Test
    public void t_a_pattern_through_an_optional_navigation_of_a_milestoned_join_is_guarded_in_the_where_and_not_in_the_dates() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/a_pattern_through_an_optional_navigation_of_a_milestoned_join_is_guarded_in_the_where_and_not_in_the_dates.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|$x.account.branch.city->startsWith('Lon'))->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account.branch.city])->sort([ascending(~Symbol)])\n}\n", "finance/trade_multi_hop/a_pattern_through_an_optional_navigation_of_a_milestoned_join_is_guarded_in_the_where_and_not_in_the_dates"), true, false);
    }

    @Test
    public void t_account_name_in_2021() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/account_name_in_2021.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Name': x|$x.account.name])->sort([ascending(~Symbol)])\n}\n", "finance/trade_multi_hop/account_name_in_2021"), true, false);
    }

    @Test
    public void t_ancestor_join_filter_kwargs_apply_at_the_query_time() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/ancestor_join_filter_kwargs_apply_at_the_query_time.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account->filter(e|$e.name == 'Acme Ltd').branch.city])\n}\n", "finance/trade_multi_hop/ancestor_join_filter_kwargs_apply_at_the_query_time"), false, false);
    }

    @Test
    public void t_ancestor_join_follows_the_query_time() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/ancestor_join_follows_the_query_time.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account.branch.city])->sort([ascending(~Symbol)])\n}\n", "finance/trade_multi_hop/ancestor_join_follows_the_query_time"), true, false);
    }

    @Test
    public void t_ancestor_join_is_milestoned() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/ancestor_join_is_milestoned.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account.branch.city])\n}\n", "finance/trade_multi_hop/ancestor_join_is_milestoned"), false, false);
    }

    @Test
    public void t_ancestor_join_keeps_its_filter_kwargs() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_multi_hop/ancestor_join_keeps_its_filter_kwargs.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol, 'Account Branch City': x|$x.account->filter(e|$e.name == 'Acme Ltd').branch.city])\n}\n", "finance/trade_multi_hop/ancestor_join_keeps_its_filter_kwargs"), false, false);
    }
}
