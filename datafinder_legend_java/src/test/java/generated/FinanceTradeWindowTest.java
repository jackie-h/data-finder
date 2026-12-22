package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_window: do not edit.
public class FinanceTradeWindowTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_running_minimum_of_an_interval() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_window/a_running_minimum_of_an_interval.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol])->extend(over([descending(~Symbol)]), ~shortest: {p, w, r|$r.'Min Expression'} : y|$y->min())->sort([ascending(~Symbol)])\n}\n", "finance/trade_window/a_running_minimum_of_an_interval"), true, false);
    }
}
