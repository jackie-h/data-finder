package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_one_way_association: do not edit.
public class FinanceTradeOneWayAssociationTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_one_way_association_can_be_filtered_on() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_one_way_association/one_way_association_can_be_filtered_on.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->filter(x|($x.instrument.price > 1000.0))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_one_way_association/one_way_association_can_be_filtered_on"), false, false);
    }

    @Test
    public void t_one_way_association_is_read_with_the_association() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_one_way_association/one_way_association_is_read_with_the_association.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Instrument Price': x|$x.instrument.price, 'Account Name': x|$x.account.name])->sort([ascending(~Symbol)])\n}\n", "finance/trade_one_way_association/one_way_association_is_read_with_the_association"), true, false);
    }

    @Test
    public void t_one_way_association_join_is_anchored_to_the_query_time() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_one_way_association/one_way_association_join_is_anchored_to_the_query_time.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2023-12-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Instrument Price': x|$x.instrument.price])\n}\n", "finance/trade_one_way_association/one_way_association_join_is_anchored_to_the_query_time"), false, false);
    }

    @Test
    public void t_one_way_association_reads_through_to_the_instrument() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_one_way_association/one_way_association_reads_through_to_the_instrument.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol, 'Instrument Price': x|$x.instrument.price])->sort([ascending(~Symbol)])\n}\n", "finance/trade_one_way_association/one_way_association_reads_through_to_the_instrument"), true, false);
    }
}
