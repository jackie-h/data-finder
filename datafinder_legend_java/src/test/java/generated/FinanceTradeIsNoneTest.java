package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_is_none: do not edit.
public class FinanceTradeIsNoneTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_is_none_combined_with_a_filter() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_none_combined_with_a_filter.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|($x.account.name->isEmpty() && ($x.symbol == 'MSFT')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_none_combined_with_a_filter"), false, false);
    }

    @Test
    public void t_is_none_finds_trade_whose_account_is_not_yet_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_none_finds_trade_whose_account_is_not_yet_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account.name->isEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_none_finds_trade_whose_account_is_not_yet_live"), false, false);
    }

    @Test
    public void t_is_none_is_empty_once_the_account_is_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_none_is_empty_once_the_account_is_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|$x.account.name->isEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_none_is_empty_once_the_account_is_live"), false, false);
    }

    @Test
    public void t_is_none_through_a_milestoned_ancestor() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_none_through_a_milestoned_ancestor.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account.branch.city->isEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_none_through_a_milestoned_ancestor"), false, false);
    }

    @Test
    public void t_is_not_none_excludes_trade_whose_account_is_not_yet_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_not_none_excludes_trade_whose_account_is_not_yet_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account.name->isNotEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_not_none_excludes_trade_whose_account_is_not_yet_live"), false, false);
    }

    @Test
    public void t_is_not_none_once_the_account_is_live() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_not_none_once_the_account_is_live.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|$x.account.name->isNotEmpty())->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_is_none/is_not_none_once_the_account_is_live"), true, false);
    }

    @Test
    public void t_is_not_none_returns_each_trade_once() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_not_none_returns_each_trade_once.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->filter(x|$x.account.name->isNotEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_not_none_returns_each_trade_once"), false, false);
    }

    @Test
    public void t_is_not_none_through_a_milestoned_ancestor() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_is_none/is_not_none_through_a_milestoned_ancestor.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|$x.account.branch.city->isNotEmpty())->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_is_none/is_not_none_through_a_milestoned_ancestor"), false, false);
    }
}
