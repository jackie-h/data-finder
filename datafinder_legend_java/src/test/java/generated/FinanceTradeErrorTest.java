package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/finance/trade_error: do not edit.
public class FinanceTradeErrorTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("finance");
    }

    @Test
    public void t_a_processing_time_that_is_a_number() throws Exception {
        LegendHarness.assertError("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%20240601)->project(~[Symbol: x|$x.symbol])\n}\n", "type", "A processing time must be text, a datetime or a date");
    }

    @Test
    public void t_a_processing_time_written_in_another_format() throws Exception {
        LegendHarness.assertError("finance/models/finance_mapping_Trade.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Trade.all(%01/06/2024)->project(~[Symbol: x|$x.symbol])\n}\n", "value", "A processing time written as text must be 'YYYY-MM-DD HH:MM:SS' or 'YYYY-MM-DD'");
    }

    @Test
    @Ignore("Legend has no equivalent of to_view: it has no views to create and read back")
    public void t_a_view_with_a_processing_time() {}
}
