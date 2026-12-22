package generated;

import datafinder.LegendHarness;
import org.junit.BeforeClass;
import org.junit.Ignore;
import org.junit.Test;

// Written by datafinder_legend_java/tools/generate_legend_tests.py from datafinder_specs/specs/null_end_milestoning/null_end_price: do not edit.
public class NullEndMilestoningNullEndPriceTest {
    @BeforeClass
    public static void load() throws Exception {
        LegendHarness.loadSuite("null_end_milestoning");
    }

    @Test
    public void t_aapl_active_at_future_date() throws Exception {
        LegendHarness.assertRows("null_end_milestoning/expected/null_end_price/aapl_active_at_future_date.csv", LegendHarness.run("null_end_milestoning/models/null_end_milestoning_mapping_Price.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Price.all(%2099-01-01T00:00:00)->filter(x|($x.symbol == 'AAPL'))->project(~[Symbol: x|$x.symbol])\n}\n", "null_end_milestoning/null_end_price/aapl_active_at_future_date"), false, false);
    }

    @Test
    public void t_all_three_active_before_expiry() throws Exception {
        LegendHarness.assertRows("null_end_milestoning/expected/null_end_price/all_three_active_before_expiry.csv", LegendHarness.run("null_end_milestoning/models/null_end_milestoning_mapping_Price.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Price.all(%2021-06-01T12:00:00)->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "null_end_milestoning/null_end_price/all_three_active_before_expiry"), true, false);
    }

    @Test
    public void t_expired_row_excluded_at_2024() throws Exception {
        LegendHarness.assertRows("null_end_milestoning/expected/null_end_price/expired_row_excluded_at_2024.csv", LegendHarness.run("null_end_milestoning/models/null_end_milestoning_mapping_Price.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Price.all(%2024-06-01T12:00:00)->filter(x|($x.symbol == 'GOOG'))->project(~[Symbol: x|$x.symbol])\n}\n", "null_end_milestoning/null_end_price/expired_row_excluded_at_2024"), false, false);
    }

    @Test
    public void t_null_end_rows_active_at_2024() throws Exception {
        LegendHarness.assertRows("null_end_milestoning/expected/null_end_price/null_end_rows_active_at_2024.csv", LegendHarness.run("null_end_milestoning/models/null_end_milestoning_mapping_Price.pure", "###Pure\nfunction spec::query(): Any[*]\n{\n  spec::Price.all(%2024-06-01T12:00:00)->project(~[Symbol: x|$x.symbol])->sort([ascending(~Symbol)])\n}\n", "null_end_milestoning/null_end_price/null_end_rows_active_at_2024"), true, false);
    }
}
