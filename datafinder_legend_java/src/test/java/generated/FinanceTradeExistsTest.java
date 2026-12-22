package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_exists: do not edit.
public class FinanceTradeExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_exists_combined_with_a_filter() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/exists_combined_with_a_filter.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|($x.account->isNotEmpty() && ($x.symbol == 'AAPL')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_exists/exists_combined_with_a_filter"), false, false);
    }

    @Test
    public void t_exists_excludes_trade_whose_account_is_not_yet_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/exists_excludes_trade_whose_account_is_not_yet_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account->isNotEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_exists/exists_excludes_trade_whose_account_is_not_yet_live"), false, false);
    }

    @Test
    public void t_exists_once_the_account_is_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/exists_once_the_account_is_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|$x.account->isNotEmpty())->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_exists/exists_once_the_account_is_live"), true, false);
    }

    @Test
    public void t_exists_returns_each_trade_once() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/exists_returns_each_trade_once.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|$x.account->isNotEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_exists/exists_returns_each_trade_once"), false, false);
    }

    @Test
    public void t_exists_returns_each_trade_once_in_2021() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/exists_returns_each_trade_once_in_2021.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|$x.account->isNotEmpty())->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_exists/exists_returns_each_trade_once_in_2021"), true, false);
    }

    @Test
    public void t_exists_through_a_milestoned_ancestor() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/exists_through_a_milestoned_ancestor.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account.branch->isNotEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_exists/exists_through_a_milestoned_ancestor"), false, false);
    }

    @Test
    public void t_not_exists_finds_trade_whose_account_is_not_yet_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/not_exists_finds_trade_whose_account_is_not_yet_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account->isEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_exists/not_exists_finds_trade_whose_account_is_not_yet_live"), false, false);
    }

    @Test
    public void t_not_exists_is_empty_once_the_account_is_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_exists/not_exists_is_empty_once_the_account_is_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|$x.account->isEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_exists/not_exists_is_empty_once_the_account_is_live"), false, false);
    }
}
