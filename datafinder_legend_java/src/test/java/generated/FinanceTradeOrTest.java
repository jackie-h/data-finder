package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_or: do not edit.
public class FinanceTradeOrTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_and_then_or_applies_the_or_to_the_whole_and() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/and_then_or_applies_the_or_to_the_whole_and.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|((($x.symbol == 'AAPL') && ($x.price > 1000.0)) || ($x.symbol == 'MSFT')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/and_then_or_applies_the_or_to_the_whole_and"), false, false);
    }

    @Test
    public void t_exists_or_a_filter() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/exists_or_a_filter.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|($x.account->isNotEmpty() || ($x.symbol == 'MSFT')))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_or/exists_or_a_filter"), true, false);
    }

    @Test
    public void t_not_exists_or_a_filter() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/not_exists_or_a_filter.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-03-01T12:00:00)->filter(x|($x.account->isEmpty() || ($x.symbol == 'NOSUCH')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/not_exists_or_a_filter"), false, false);
    }

    @Test
    public void t_or_across_a_property_and_a_related_property() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_across_a_property_and_a_related_property.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|(($x.account.name == 'Beta Inc') || ($x.symbol == 'AAPL')))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_or/or_across_a_property_and_a_related_property"), true, false);
    }

    @Test
    public void t_or_chain_of_three() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_chain_of_three.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|((($x.symbol == 'AAPL') || ($x.symbol == 'GOOG')) || ($x.symbol == 'MSFT')))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_or/or_chain_of_three"), true, false);
    }

    @Test
    public void t_or_on_different_properties() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_on_different_properties.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|(($x.symbol == 'NOSUCH') || ($x.price > 200.0)))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/or_on_different_properties"), false, false);
    }

    @Test
    public void t_or_returns_rows_matching_either_side() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_returns_rows_matching_either_side.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|(($x.symbol == 'AAPL') || ($x.symbol == 'MSFT')))->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "finance/trade_or/or_returns_rows_matching_either_side"), true, false);
    }

    @Test
    public void t_or_then_and_applies_the_and_to_the_whole_or() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_then_and_applies_the_and_to_the_whole_or.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|((($x.symbol == 'AAPL') || ($x.symbol == 'MSFT')) && ($x.price > 200.0)))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/or_then_and_applies_the_and_to_the_whole_or"), false, false);
    }

    @Test
    public void t_or_where_neither_side_matches() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_where_neither_side_matches.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|(($x.symbol == 'NOSUCH') || ($x.symbol == 'ALSONOSUCH')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/or_where_neither_side_matches"), false, false);
    }

    @Test
    public void t_or_where_only_the_related_property_matches() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_where_only_the_related_property_matches.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|(($x.account.name == 'Beta Inc') || ($x.symbol == 'NOSUCH')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/or_where_only_the_related_property_matches"), false, false);
    }

    @Test
    public void t_or_where_only_the_right_side_matches() throws Exception {
        LegendHarness.assertRows("finance/expected/trade_or/or_where_only_the_right_side_matches.csv", LegendHarness.run("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%2024-09-01T12:00:00)->filter(x|(($x.symbol == 'NOSUCH') || ($x.symbol == 'MSFT')))->project(~[Symbol: x|$x.symbol])\n}\n", "finance/trade_or/or_where_only_the_right_side_matches"), false, false);
    }
}
