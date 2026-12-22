package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_to_many_exists: do not edit.
public class FinanceTradeToManyExistsTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_exists_to_many_through_to_one_steps_is_one_row_per_trade() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_to_many_exists/exists_to_many_through_to_one_steps_is_one_row_per_trade.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|$x.account.branch.accounts->isNotEmpty())->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_to_many_exists/exists_to_many_through_to_one_steps_is_one_row_per_trade"), true, false);
    }
}
