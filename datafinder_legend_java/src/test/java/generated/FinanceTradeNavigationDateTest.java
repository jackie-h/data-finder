package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_navigation_date: do not edit.
public class FinanceTradeNavigationDateTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_call_with_a_time_does_not_change_the_plain_accessor() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_navigation_date/a_call_with_a_time_does_not_change_the_plain_accessor.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Name': x|$x.account.name])->sort([ascending(~Symbol)])\n}\n", "finance/trade_navigation_date/a_call_with_a_time_does_not_change_the_plain_accessor"), true, false);
    }

    @Test
    public void t_navigation_given_its_own_processing_time_uses_it() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_navigation_date/navigation_given_its_own_processing_time_uses_it.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Name': x|$x.account->filter(e|$e.processing_time == '2023-12-01 12:00:00').name])->sort([ascending(~Symbol)])\n}\n", "finance/trade_navigation_date/navigation_given_its_own_processing_time_uses_it"), true, false);
    }

    @Test
    public void t_navigation_time_given_as_a_datetime() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_navigation_date/navigation_time_given_as_a_datetime.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Name': x|$x.account->filter(e|$e.processing_time == %2023-12-01T12:00:00).name])->sort([ascending(~Symbol)])\n}\n", "finance/trade_navigation_date/navigation_time_given_as_a_datetime"), true, false);
    }

    @Test
    public void t_navigation_without_a_time_of_its_own_uses_the_querys() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_navigation_date/navigation_without_a_time_of_its_own_uses_the_querys.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Name': x|$x.account.name])->sort([ascending(~Symbol)])\n}\n", "finance/trade_navigation_date/navigation_without_a_time_of_its_own_uses_the_querys"), true, false);
    }

    @Test
    public void t_sibling_navigation_keeps_the_querys_time() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_navigation_date/sibling_navigation_keeps_the_querys_time.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Account Name': x|$x.account->filter(e|$e.processing_time == '2023-12-01 12:00:00').name, 'Instrument Price': x|$x.instrument.price])->sort([ascending(~Symbol)])\n}\n", "finance/trade_navigation_date/sibling_navigation_keeps_the_querys_time"), true, false);
    }
}
